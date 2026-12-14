package hooks

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/protocol"
)

// Env provides process environment metadata for hook execution.
type Env struct {
	RexSession     string
	RexBlock       string
	AgentID        string
	AgentName      string
	Zone           string
	Policy         protocol.Policy
	RootSessionRef string
	PID            int
}

// EnvFromOS reads hook environment variables from the current process.
func EnvFromOS() Env {
	return Env{
		RexSession:     os.Getenv("REX_SESSION"),
		RexBlock:       os.Getenv("REX_BLOCK"),
		AgentID:        os.Getenv("AGENTBUS_ID"),
		AgentName:      os.Getenv("AGENTBUS_NAME"),
		Zone:           os.Getenv("AGENTBUS_ZONE"),
		Policy:         protocol.Policy(os.Getenv("AGENTBUS_POLICY")),
		RootSessionRef: os.Getenv("ANTIGRAVITY_ROOT_CONVERSATION_ID"),
		PID:            os.Getppid(),
	}
}

// isSubagentHook reports whether a hook invocation originated from an ephemeral
// child subagent rather than the top-level pane session. Subagents inherit the
// parent's terminal env (such as REX_BLOCK), so letting them drain would steal
// messages addressed to the parent session.
func isSubagentHook(harness protocol.Harness, env Env, payload map[string]any, sessionRef string) bool {
	// Claude Code sets agent_id / agent_type on subagent hook payloads.
	if firstString(payload, "agent_id", "agentId", "agent_type", "agentType", "subagent_id", "parent_thread_id") != "" {
		return true
	}
	// Antigravity sets ANTIGRAVITY_ROOT_CONVERSATION_ID; child subagents have a distinct conversationId.
	if harness == protocol.HarnessAgy && env.RootSessionRef != "" && sessionRef != "" && env.RootSessionRef != sessionRef {
		return true
	}
	return false
}

// Run executes a harness lifecycle hook, reading JSON stdin and writing the
// harness-appropriate JSON or text output to stdout.
// Hooks fail open when the daemon is unreachable so they never break an agent.
func Run(ctx context.Context, c *client.Client, harness protocol.Harness, event string, env Env, stdin io.Reader, stdout io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	raw, _ := io.ReadAll(io.LimitReader(stdin, 1<<20))
	var payload map[string]any
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &payload)
	}

	sessionRef := firstString(payload, "conversationId", "session_id", "sessionId")
	if isSubagentHook(harness, env, payload, sessionRef) {
		return writeEmpty(harness, stdout)
	}
	cwd := firstString(payload, "cwd")
	if cwd == "" {
		if ws, ok := payload["workspacePaths"].([]any); ok && len(ws) > 0 {
			if s, ok := ws[0].(string); ok {
				cwd = s
			}
		}
	}

	agentID := resolveAgentID(env, sessionRef)
	muxLoc := protocol.MuxLocation{}
	if env.RexBlock != "" {
		muxLoc = protocol.MuxLocation{
			Backend:   "rex",
			SessionID: env.RexSession,
			BlockID:   env.RexBlock,
		}
	}

	normEvent := strings.ToLower(strings.TrimSpace(event))

	switch normEvent {
	case "session-start", "sessionstart":
		_, _ = c.Register(ctx, protocol.RegisterRequest{
			ID:         agentID,
			Name:       env.AgentName,
			Harness:    harness,
			Cwd:        cwd,
			Zone:       env.Zone,
			Policy:     env.Policy,
			State:      protocol.StateIdle,
			SessionRef: sessionRef,
			PID:        env.PID,
			Mux:        muxLoc,
		})
		return writeEmpty(harness, stdout)

	case "pre-invocation", "preinvocation", "user-prompt", "userpromptsubmit", "pre-tool", "pretooluse", "post-tool", "posttooluse":
		// Ensure the agent is registered if the daemon restarted mid-session.
		if agentID != "" {
			if _, err := c.UpdateState(ctx, protocol.StateUpdateRequest{
				ID:    agentID,
				State: protocol.StateWorking,
			}); err != nil {
				_, _ = c.Register(ctx, protocol.RegisterRequest{
					ID:         agentID,
					Name:       env.AgentName,
					Harness:    harness,
					Cwd:        cwd,
					Zone:       env.Zone,
					Policy:     env.Policy,
					State:      protocol.StateWorking,
					SessionRef: sessionRef,
					PID:        env.PID,
					Mux:        muxLoc,
				})
			}
		}

		if agentID == "" {
			return writeEmpty(harness, stdout)
		}
		drained, err := c.Drain(ctx, agentID, false)
		if err != nil || len(drained.Messages) == 0 {
			return writeEmpty(harness, stdout)
		}
		text := FormatMessages(drained.Messages)
		return writeInject(harness, normEvent, payload, text, stdout)

	case "stop":
		if agentID == "" {
			return writeEmpty(harness, stdout)
		}
		drained, err := c.Drain(ctx, agentID, false)
		if err == nil && len(drained.Messages) > 0 {
			text := FormatMessages(drained.Messages)
			return writeStopContinue(harness, text, stdout)
		}
		_, _ = c.UpdateState(ctx, protocol.StateUpdateRequest{
			ID:    agentID,
			State: protocol.StateIdle,
		})
		return writeEmpty(harness, stdout)

	default:
		return fmt.Errorf("unsupported hook event %q", event)
	}
}

func resolveAgentID(env Env, sessionRef string) string {
	if env.AgentID != "" {
		return env.AgentID
	}
	if env.RexBlock != "" {
		return env.RexBlock
	}
	return sessionRef
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// FormatMessages renders incoming messages as a clean block suitable for model context injection.
func FormatMessages(msgs []protocol.Message) string {
	var b strings.Builder
	b.WriteString("<agentbus_messages>\n")
	for _, m := range msgs {
		from := m.FromName
		if m.FromHarness != "" {
			from += " (" + string(m.FromHarness) + ")"
		}
		fmt.Fprintf(&b, "<message id=%q from=%q from_id=%q sent_at=%q", m.ID, from, m.FromID, m.CreatedAt.Format(time.RFC3339))
		if m.ReplyTo != "" {
			fmt.Fprintf(&b, " reply_to=%q", m.ReplyTo)
		}
		b.WriteString(">\n")
		b.WriteString(m.Body)
		b.WriteString("\n</message>\n")
	}
	b.WriteString("Reply with send_message (MCP) or `agentbus send <from_id> \"...\"` if a response is expected.\n")
	b.WriteString("</agentbus_messages>")
	return b.String()
}

func writeEmpty(harness protocol.Harness, w io.Writer) error {
	if harness == protocol.HarnessCodex {
		return nil
	}
	_, err := io.WriteString(w, "{}\n")
	return err
}

func writeInject(harness protocol.Harness, normEvent string, payload map[string]any, text string, w io.Writer) error {
	switch harness {
	case protocol.HarnessAgy:
		out := map[string]any{
			"injectSteps": []map[string]any{
				{
					"systemMessage": map[string]any{
						"systemMessage": text,
					},
				},
			},
		}
		return json.NewEncoder(w).Encode(out)

	case protocol.HarnessClaude:
		evName := firstString(payload, "hook_event_name", "hookEventName")
		if evName == "" {
			switch normEvent {
			case "user-prompt", "userpromptsubmit":
				evName = "UserPromptSubmit"
			case "pre-tool", "pretooluse":
				evName = "PreToolUse"
			default:
				evName = "PostToolUse"
			}
		}
		out := map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName":     evName,
				"additionalContext": text,
			},
		}
		return json.NewEncoder(w).Encode(out)

	case protocol.HarnessCodex:
		_, err := fmt.Fprintln(w, text)
		return err

	default:
		_, err := fmt.Fprintln(w, text)
		return err
	}
}

func writeStopContinue(harness protocol.Harness, text string, w io.Writer) error {
	switch harness {
	case protocol.HarnessAgy:
		out := map[string]any{
			"decision": "continue",
			"reason":   text,
		}
		return json.NewEncoder(w).Encode(out)

	case protocol.HarnessClaude:
		out := map[string]any{
			"decision": "block",
			"reason":   text,
		}
		return json.NewEncoder(w).Encode(out)

	case protocol.HarnessCodex:
		_, err := fmt.Fprintln(w, text)
		return err

	default:
		_, err := fmt.Fprintln(w, text)
		return err
	}
}
