package hooks_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/daemon"
	"github.com/stianfro/agentbus/internal/hooks"
	"github.com/stianfro/agentbus/internal/protocol"
)

func TestAgyAndClaudeAndCodexHooks(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "bus.sock")
	srv, err := daemon.New(daemon.Config{SocketPath: sock})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Shutdown(context.Background()) }()

	c := client.New(sock)
	ctx := context.Background()

	// 1. agy SessionStart registers via REX_BLOCK + stdin conversationId.
	agyEnv := hooks.Env{RexSession: "s1", RexBlock: "blk:agy"}
	var out bytes.Buffer
	if err := hooks.Run(ctx, c, protocol.HarnessAgy, "session-start", agyEnv, strings.NewReader(`{"conversationId":"conv-1","cwd":"/repo"}`), &out); err != nil {
		t.Fatalf("agy session-start: %v", err)
	}

	// Send message to agy.
	_, err = c.Send(ctx, protocol.SendRequest{FromName: "claude-1", FromHarness: protocol.HarnessClaude, To: "blk:agy", Body: "Tests passed!"})
	if err != nil {
		t.Fatalf("send to agy: %v", err)
	}

	// 2. agy PreInvocation injects strict protojson systemMessage.
	out.Reset()
	if err := hooks.Run(ctx, c, protocol.HarnessAgy, "pre-invocation", agyEnv, strings.NewReader(`{"invocationNum":1}`), &out); err != nil {
		t.Fatalf("agy pre-invocation: %v", err)
	}
	var agyInject map[string]any
	if err := json.Unmarshal(out.Bytes(), &agyInject); err != nil {
		t.Fatalf("parse agy inject: %v (%s)", err, out.String())
	}
	steps, ok := agyInject["injectSteps"].([]any)
	if !ok || len(steps) != 1 || !strings.Contains(out.String(), "Tests passed!") {
		t.Fatalf("unexpected agy inject payload: %s", out.String())
	}

	// 3. Claude Stop blocks stop when unread message arrived mid-turn.
	claudeEnv := hooks.Env{RexSession: "s1", RexBlock: "blk:claude"}
	_ = hooks.Run(ctx, c, protocol.HarnessClaude, "session-start", claudeEnv, strings.NewReader(`{"session_id":"cc-1","cwd":"/repo"}`), &bytes.Buffer{})
	_, _ = c.Send(ctx, protocol.SendRequest{FromName: "agy-1", To: "blk:claude", Body: "Wait, also check lint."})

	out.Reset()
	if err := hooks.Run(ctx, c, protocol.HarnessClaude, "stop", claudeEnv, strings.NewReader(`{}`), &out); err != nil {
		t.Fatalf("claude stop: %v", err)
	}
	var claudeStop map[string]any
	if err := json.Unmarshal(out.Bytes(), &claudeStop); err != nil {
		t.Fatalf("parse claude stop: %v", err)
	}
	if claudeStop["decision"] != "block" || !strings.Contains(claudeStop["reason"].(string), "check lint") {
		t.Fatalf("unexpected claude stop output: %s", out.String())
	}

	// 4. Codex PreToolUse emits plain stdout text.
	codexEnv := hooks.Env{RexSession: "s1", RexBlock: "blk:codex"}
	_ = hooks.Run(ctx, c, protocol.HarnessCodex, "session-start", codexEnv, strings.NewReader(`{"session_id":"cx-1","cwd":"/repo"}`), &bytes.Buffer{})
	_, _ = c.Send(ctx, protocol.SendRequest{FromName: "agy-1", To: "blk:codex", Body: "Heads up on API change."})

	out.Reset()
	if err := hooks.Run(ctx, c, protocol.HarnessCodex, "pre-tool", codexEnv, strings.NewReader(`{}`), &out); err != nil {
		t.Fatalf("codex pre-tool: %v", err)
	}
	if !strings.Contains(out.String(), "<agentbus_messages>") || !strings.Contains(out.String(), "API change") {
		t.Fatalf("unexpected codex output: %s", out.String())
	}

	// 5. Fail-open when daemon socket is missing.
	deadClient := client.New(filepath.Join(t.TempDir(), "missing.sock"))
	out.Reset()
	if err := hooks.Run(ctx, deadClient, protocol.HarnessAgy, "pre-invocation", agyEnv, strings.NewReader(`{}`), &out); err != nil {
		t.Fatalf("expected fail-open, got err: %v", err)
	}
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("expected {} on fail-open, got %q", out.String())
	}
}
