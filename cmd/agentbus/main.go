package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/daemon"
	"github.com/stianfro/agentbus/internal/hooks"
	"github.com/stianfro/agentbus/internal/mcp"
	"github.com/stianfro/agentbus/internal/mux"
	"github.com/stianfro/agentbus/internal/protocol"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "agentbus: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage()
		return nil
	}

	socket := daemon.DefaultSocketPath()
	// Allow global --socket before the subcommand.
	if args[0] == "--socket" && len(args) >= 3 {
		socket = args[1]
		args = args[2:]
	} else if strings.HasPrefix(args[0], "--socket=") {
		socket = strings.TrimPrefix(args[0], "--socket=")
		args = args[1:]
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "help", "-h", "--help":
		printUsage()
		return nil
	case "version", "--version":
		if commit != "none" || date != "unknown" {
			fmt.Printf("agentbus %s (commit %s, built %s)\n", version, commit, date)
		} else {
			fmt.Printf("agentbus %s\n", version)
		}
		return nil
	case "daemon":
		return cmdDaemon(socket, rest)
	case "ls", "list":
		return cmdList(socket, rest)
	case "send":
		return cmdSend(socket, rest)
	case "read", "inbox":
		return cmdRead(socket, rest)
	case "register":
		return cmdRegister(socket, rest)
	case "policy":
		return cmdPolicy(socket, rest)
	case "watch":
		return cmdWatch(socket, rest)
	case "mcp":
		return cmdMCP(socket, rest)
	case "hook":
		return cmdHook(socket, rest)
	case "setup":
		return cmdSetup(rest)
	default:
		return fmt.Errorf("unknown command %q (run 'agentbus help')", sub)
	}
}

func printUsage() {
	fmt.Print(`agentbus - local cross-harness messaging bus for AI coding agents

Usage:
  agentbus [--socket PATH] <command> [flags]

Commands:
  daemon    Run the local Unix-socket message bus daemon
  ls        List active agents across harnesses
  send      Send a plain-text message to another agent
  read      Read (and drain) unread messages for this agent
  register  Register or update this agent on the bus
  policy    Set inbound policy for this agent (accept | passive | refuse)
  watch     Stream live bus events (messages, registrations, wake-ups)
  mcp       Run the stdio MCP server (list_agents, send_message, read_messages)
  hook      Run a lifecycle hook adapter (agy | claude | codex)
  setup     Print hook/MCP/plugin setup snippets for a harness
  version   Print version
`)
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func cmdDaemon(defaultSock string, args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	sock := fs.String("socket", defaultSock, "Unix domain socket path")
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "Directory for JSONL message log (empty disables disk log)")
	muxName := fs.String("mux", "rex", "Terminal multiplexer backend: rex or none")
	defaultPolicy := fs.String("default-policy", "accept", "Default inbound policy: accept, passive, or refuse")
	nudgeDelay := fs.Duration("nudge-delay", 1500*time.Millisecond, "Debounce window before waking an idle pane")
	discoverEvery := fs.Duration("discover-interval", 5*time.Second, "How often to poll the multiplexer for agents")
	var denyZones multiFlag
	fs.Var(&denyZones, "deny-zone", "Deny cross-zone messages, e.g. zone-a:zone-b (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if envDeny := os.Getenv("AGENTBUS_DENY_ZONES"); envDeny != "" {
		denyZones = append(denyZones, envDeny)
	}
	rules, err := daemon.ParseZoneRules(denyZones)
	if err != nil {
		return err
	}

	pol := protocol.Policy(*defaultPolicy)
	if !protocol.ValidPolicy(pol) {
		return fmt.Errorf("invalid --default-policy %q", *defaultPolicy)
	}

	var backend mux.Backend
	switch strings.ToLower(*muxName) {
	case "rex":
		backend = mux.NewRex("rex")
	case "none", "":
		backend = mux.Noop{}
	default:
		return fmt.Errorf("unsupported --mux %q (supported: rex, none)", *muxName)
	}

	srv, err := daemon.New(daemon.Config{
		SocketPath:       *sock,
		StateDir:         *stateDir,
		DefaultPolicy:    pol,
		DenyZones:        rules,
		Mux:              backend,
		DiscoverInterval: *discoverEvery,
		Wakeup: daemon.WakeupConfig{
			NudgeDelay: *nudgeDelay,
		},
	})
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "agentbus daemon listening on %s (mux=%s, default_policy=%s)\n", srv.SocketPath(), backend.Name(), pol)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(ctx)
}

func cmdList(sock string, args []string) error {
	fs := flag.NewFlagSet("ls", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output JSON")
	refresh := fs.Bool("refresh", true, "Trigger a multiplexer discovery pass first")
	if err := fs.Parse(args); err != nil {
		return err
	}

	c := client.New(sock)
	agents, err := c.ListAgents(context.Background(), *refresh)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(agents)
	}
	if len(agents) == 0 {
		fmt.Println("no active agents")
		return nil
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tID\tHARNESS\tSTATE\tPOLICY\tUNREAD\tZONE\tCWD\tSUMMARY")
	for _, a := range agents {
		zone := a.Zone
		if zone == "" {
			zone = "-"
		}
		summary := a.Summary
		if len(summary) > 48 {
			summary = summary[:45] + "..."
		}
		shortID := a.ID
		if len(shortID) > 8 {
			shortID = shortID[len(shortID)-6:]
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			a.Name, shortID, a.Harness, a.State, a.Policy, a.UnreadCount, zone, shortenHome(a.Cwd), summary)
	}
	return tw.Flush()
}

func cmdSend(sock string, args []string) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	fromID := fs.String("from", currentAgentID(), "Sender agent ID")
	fromName := fs.String("from-name", os.Getenv("AGENTBUS_NAME"), "Sender display name")
	fromZone := fs.String("zone", os.Getenv("AGENTBUS_ZONE"), "Sender trust zone")
	replyTo := fs.String("reply-to", "", "Message ID being replied to")
	asJSON := fs.Bool("json", false, "Output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) < 1 {
		return fmt.Errorf("usage: agentbus send [flags] <target> <message|->")
	}
	target := pos[0]
	var body string
	if len(pos) == 1 || (len(pos) == 2 && pos[1] == "-") {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		body = string(b)
	} else {
		body = strings.Join(pos[1:], " ")
	}

	c := client.New(sock)
	resp, err := c.Send(context.Background(), protocol.SendRequest{
		FromID:      *fromID,
		FromName:    *fromName,
		FromHarness: detectCurrentHarness(),
		FromZone:    *fromZone,
		To:          target,
		Body:        body,
		ReplyTo:     *replyTo,
	})
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(resp)
	}
	fmt.Printf("sent %s -> %s (%s)\n", resp.Message.ID, resp.Message.ToName, resp.Status)
	return nil
}

func cmdRead(sock string, args []string) error {
	fs := flag.NewFlagSet("read", flag.ContinueOnError)
	agentRef := fs.String("agent", currentAgentID(), "Agent ID or name (defaults to current session/Rex block)")
	peek := fs.Bool("peek", false, "Read without marking messages delivered")
	asJSON := fs.Bool("json", false, "Output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *agentRef == "" {
		return fmt.Errorf("cannot determine agent ID; pass --agent or set AGENTBUS_ID / run inside Rex")
	}

	c := client.New(sock)
	resp, err := c.Drain(context.Background(), *agentRef, *peek)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(resp)
	}
	if len(resp.Messages) == 0 {
		fmt.Println("no unread messages")
		return nil
	}
	fmt.Println(hooks.FormatMessages(resp.Messages))
	return nil
}

func cmdRegister(sock string, args []string) error {
	fs := flag.NewFlagSet("register", flag.ContinueOnError)
	id := fs.String("id", currentAgentID(), "Agent ID (defaults to REX_BLOCK)")
	name := fs.String("name", os.Getenv("AGENTBUS_NAME"), "Human-friendly agent name")
	harness := fs.String("harness", string(detectCurrentHarness()), "Harness: agy, claude, codex, opencode, custom")
	cwd := fs.String("cwd", "", "Working directory (defaults to current dir)")
	zone := fs.String("zone", os.Getenv("AGENTBUS_ZONE"), "Optional trust zone")
	policy := fs.String("policy", os.Getenv("AGENTBUS_POLICY"), "Inbound policy: accept, passive, refuse")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *cwd == "" {
		*cwd, _ = os.Getwd()
	}
	var muxLoc protocol.MuxLocation
	if blk := os.Getenv("REX_BLOCK"); blk != "" {
		muxLoc = protocol.MuxLocation{
			Backend:   "rex",
			SessionID: os.Getenv("REX_SESSION"),
			BlockID:   blk,
		}
	}

	c := client.New(sock)
	agent, err := c.Register(context.Background(), protocol.RegisterRequest{
		ID:         *id,
		Name:       *name,
		Harness:    protocol.Harness(*harness),
		Cwd:        *cwd,
		Zone:       *zone,
		Policy:     protocol.Policy(*policy),
		State:      protocol.StateIdle,
		SessionRef: os.Getenv("ANTIGRAVITY_CONVERSATION_ID"),
		PID:        os.Getppid(),
		Mux:        muxLoc,
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(agent)
}

func cmdPolicy(sock string, args []string) error {
	fs := flag.NewFlagSet("policy", flag.ContinueOnError)
	agentRef := fs.String("agent", currentAgentID(), "Agent ID or name")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) != 1 {
		return fmt.Errorf("usage: agentbus policy [--agent ID] <accept|passive|refuse>")
	}
	if *agentRef == "" {
		return fmt.Errorf("cannot determine agent ID; pass --agent")
	}
	pol := protocol.Policy(pos[0])
	if !protocol.ValidPolicy(pol) {
		return fmt.Errorf("invalid policy %q (must be accept, passive, or refuse)", pol)
	}
	c := client.New(sock)
	agent, err := c.UpdateState(context.Background(), protocol.StateUpdateRequest{
		ID:     *agentRef,
		Policy: pol,
	})
	if err != nil {
		return err
	}
	fmt.Printf("%s policy=%s\n", agent.Name, agent.Policy)
	return nil
}

func cmdWatch(sock string, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Emit raw NDJSON events")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	c := client.New(sock)
	enc := json.NewEncoder(os.Stdout)
	return c.Watch(ctx, func(ev protocol.Event) {
		if *asJSON {
			_ = enc.Encode(ev)
			return
		}
		ts := ev.Timestamp.Local().Format("15:04:05")
		switch ev.Type {
		case "message_sent":
			fmt.Printf("[%s] SEND %s -> %s (%s): %s\n", ts, ev.Message.FromName, ev.Message.ToName, ev.Message.ID, oneLine(ev.Message.Body, 120))
		case "message_delivered":
			fmt.Printf("[%s] READ %s <- %s (%s)\n", ts, ev.Message.ToName, ev.Message.FromName, ev.Message.ID)
		case "wakeup_sent":
			fmt.Printf("[%s] WAKE %s: %s\n", ts, ev.Agent.Name, ev.Detail)
		case "wakeup_skipped":
			fmt.Printf("[%s] SKIP %s: %s\n", ts, ev.Agent.Name, ev.Detail)
		case "agent_registered":
			fmt.Printf("[%s] JOIN %s (%s, %s)\n", ts, ev.Agent.Name, ev.Agent.Harness, ev.Agent.ID)
		case "agent_removed":
			fmt.Printf("[%s] LEFT %s (%s)\n", ts, ev.Agent.Name, ev.Agent.ID)
		default:
			fmt.Printf("[%s] %s %s\n", ts, ev.Type, ev.Detail)
		}
	})
}

func cmdMCP(sock string, args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	id := fs.String("id", currentAgentID(), "Caller agent ID")
	name := fs.String("name", os.Getenv("AGENTBUS_NAME"), "Caller display name")
	harness := fs.String("harness", string(detectCurrentHarness()), "Caller harness")
	zone := fs.String("zone", os.Getenv("AGENTBUS_ZONE"), "Caller trust zone")
	if err := fs.Parse(args); err != nil {
		return err
	}

	srv := mcp.NewServer(client.New(sock), mcp.Identity{
		AgentID: *id,
		Name:    *name,
		Harness: protocol.Harness(*harness),
		Zone:    *zone,
	})
	return srv.Serve(context.Background(), os.Stdin, os.Stdout)
}

func cmdHook(sock string, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: agentbus hook <agy|claude|codex> <session-start|pre-invocation|user-prompt|pre-tool|post-tool|stop>")
	}
	harness := protocol.Harness(strings.ToLower(args[0]))
	event := args[1]
	return hooks.Run(context.Background(), client.New(sock), harness, event, hooks.EnvFromOS(), os.Stdin, os.Stdout)
}

func cmdSetup(args []string) error {
	target := "all"
	if len(args) > 0 {
		target = strings.ToLower(args[0])
	}
	switch target {
	case "agy":
		fmt.Print(setupAgy)
	case "claude":
		fmt.Print(setupClaude)
	case "codex":
		fmt.Print(setupCodex)
	case "opencode":
		fmt.Print(setupOpenCode)
	case "all":
		fmt.Print(setupAgy, "\n", setupClaude, "\n", setupCodex, "\n", setupOpenCode)
	default:
		return fmt.Errorf("unknown harness %q (supported: agy, claude, codex, opencode, all)", target)
	}
	return nil
}

func currentAgentID() string {
	if id := os.Getenv("AGENTBUS_ID"); id != "" {
		return id
	}
	if blk := os.Getenv("REX_BLOCK"); blk != "" {
		return blk
	}
	if cid := os.Getenv("ANTIGRAVITY_CONVERSATION_ID"); cid != "" {
		return cid
	}
	return ""
}

func detectCurrentHarness() protocol.Harness {
	if h := os.Getenv("AGENTBUS_HARNESS"); h != "" {
		return protocol.Harness(strings.ToLower(h))
	}
	if os.Getenv("ANTIGRAVITY_AGENT") != "" || os.Getenv("ANTIGRAVITY_CONVERSATION_ID") != "" {
		return protocol.HarnessAgy
	}
	if os.Getenv("CLAUDECODE") != "" || os.Getenv("CLAUDE_CODE_ENTRYPOINT") != "" {
		return protocol.HarnessClaude
	}
	if os.Getenv("CODEX_THREAD_ID") != "" || os.Getenv("CODEX_SANDBOX") != "" {
		return protocol.HarnessCodex
	}
	if os.Getenv("OPENCODE") != "" {
		return protocol.HarnessOpenCode
	}
	return protocol.HarnessCustom
}

func shortenHome(p string) string {
	if p == "" {
		return "-"
	}
	if home, err := os.UserHomeDir(); err == nil && strings.HasPrefix(p, home) {
		return "~" + strings.TrimPrefix(p, home)
	}
	return p
}

func oneLine(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > maxLen {
		return s[:maxLen-3] + "..."
	}
	return s
}

const setupAgy = `=== Antigravity CLI (agy) ===
1. Hooks (~/.gemini/config/hooks.json or .agents/hooks.json):
{
  "agentbus": {
    "SessionStart": [{ "command": "agentbus hook agy session-start", "timeout": 5 }],
    "PreInvocation": [{ "command": "agentbus hook agy pre-invocation", "timeout": 5 }],
    "Stop": [{ "command": "agentbus hook agy stop", "timeout": 5 }]
  }
}

2. Optional MCP (~/.gemini/config/mcp_config.json):
{
  "mcpServers": {
    "agentbus": { "command": "agentbus", "args": ["mcp"] }
  }
}
`

const setupClaude = `=== Claude Code ===
1. Hooks (~/.claude/settings.json):
{
  "hooks": {
    "SessionStart": [{ "hooks": [{ "type": "command", "command": "agentbus hook claude session-start", "timeout": 5 }] }],
    "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "agentbus hook claude user-prompt", "timeout": 5 }] }],
    "PostToolUse": [{ "matcher": "*", "hooks": [{ "type": "command", "command": "agentbus hook claude post-tool", "timeout": 5 }] }],
    "Stop": [{ "hooks": [{ "type": "command", "command": "agentbus hook claude stop", "timeout": 5 }] }]
  }
}

2. Optional MCP:
claude mcp add agentbus -- agentbus mcp
`

const setupCodex = `=== OpenAI Codex CLI ===
1. Hooks (~/.codex/hooks.json):
{
  "hooks": {
    "SessionStart": [{ "matcher": "startup", "hooks": [{ "type": "command", "command": "agentbus hook codex session-start", "timeout": 5 }] }],
    "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "agentbus hook codex user-prompt", "timeout": 5 }] }],
    "PreToolUse": [{ "matcher": "*", "hooks": [{ "type": "command", "command": "agentbus hook codex pre-tool", "timeout": 5 }] }],
    "Stop": [{ "hooks": [{ "type": "command", "command": "agentbus hook codex stop", "timeout": 5 }] }]
  }
}

2. Optional MCP:
codex mcp add agentbus -- agentbus mcp
`

const setupOpenCode = `=== OpenCode ===
1. Copy contrib/opencode/agentbus.ts into ~/.config/opencode/plugins/agentbus.ts
2. Optional MCP:
opencode mcp add agentbus -- agentbus mcp
`
