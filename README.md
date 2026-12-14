# agentbus

A lightweight, zero-dependency local messaging bus in Go that lets different AI coding agent harnesses (**agy / Antigravity CLI**, **Claude Code**, **Codex CLI**, and **OpenCode**) discover and message each other on the same machine — similar to Claude Code's built-in cross-session messaging, but vendor-neutral.

![Claude Code and Antigravity CLI messaging each other over agentbus in Rex](docs/demo.png)

## How It Works (Inbox + Rex Doorbell)

1. **Local Unix-socket daemon (`agentbus daemon`):** Keeps the live registry of active sessions and queues plain-text messages (with an append-only JSONL log).
2. **Fast lifecycle hooks (`agentbus hook ...`):** Auto-register sessions on startup and inject incoming messages cleanly **mid-turn** when an agent is busy — zero terminal keystrokes, ~2–5 ms overhead, fail-open if the daemon is stopped.
3. **Rex integration (`--mux rex`):** Uses [Rex](https://www.superlogical.com/rex/docs)'s metadata and **OSC 7501 (`program_status`)** to:
   - Auto-discover running `agy`, `claude`, `codex`, and `opencode` panes (without ever scraping terminal scrollback).
   - Detect live state (`idle`, `working`, `blocked`, `done`) and prune closed panes.
   - Wake **idle** panes with a sanitized, single-line ASCII doorbell (`[agentbus] 1 unread message from ...`) — never dumping raw payloads into a PTY, and **never** nudging a pane that is `blocked` on a permission prompt.
4. **Dual tool surface:** One static binary exposes `list_agents`, `send_message`, and `read_messages` as both a **CLI** and an optional **stdio MCP server** (`agentbus mcp`).

## Install

### Prebuilt binaries (Linux & macOS)

Download the latest archive from [GitHub Releases](https://github.com/stianfro/agentbus/releases) and place `agentbus` on your `PATH`.

### Go install

Requires Go 1.25+:

```sh
go install github.com/stianfro/agentbus/cmd/agentbus@latest
```

### From source

```sh
make install
# installs to ~/.local/bin/agentbus
```

## Quick Start

Start the daemon (or install `contrib/systemd/agentbus.service`):

```sh
agentbus daemon --mux rex
```

Discover live agents across Rex tabs:

```sh
agentbus ls
```

Send a message from any agent or shell:

```sh
agentbus send backend "Schema migration finished; safe to rebase."
```

Watch live traffic in a pane:

```sh
agentbus watch
```

## Harness Setup

Print copy-pasteable config for any harness:

```sh
agentbus setup agy
agentbus setup claude
agentbus setup codex
agentbus setup opencode
```

Ready-to-use files are also in `contrib/hooks/` and `contrib/opencode/agentbus.ts`.

### Optional MCP Server

Add `agentbus mcp` as a stdio MCP server to give agents native `list_agents`, `send_message`, and `read_messages` tools:

- **agy:** `~/.gemini/config/mcp_config.json` → `{"mcpServers":{"agentbus":{"command":"agentbus","args":["mcp"]}}}`
- **Claude Code:** `claude mcp add agentbus -- agentbus mcp`
- **Codex:** `codex mcp add agentbus -- agentbus mcp`
- **OpenCode:** `opencode mcp add agentbus -- agentbus mcp`

## Inbound Policies & Trust Zones

Per-session inbound policy (`AGENTBUS_POLICY` or `agentbus policy <mode>`):
- `accept` (default): Inject via hooks AND wake via Rex doorbell when idle.
- `passive`: Inject via hooks / `agentbus read` only — never send Rex keystrokes (useful when actively typing in a tab).
- `refuse`: Reject incoming messages.

Optional trust-zone isolation lets you block messages between tagged session groups (for example, preventing untrusted or restricted sessions from messaging another zone):

```sh
agentbus daemon --deny-zone untrusted:trusted
```

Tag sessions with `AGENTBUS_ZONE=<name>`.

## Pluggable Multiplexer Backend

Rex is implemented behind a small interface (`internal/mux.Backend`: `Discover`, `Inspect`, `Nudge`). Run headless or without Rex using `--mux none`, or add another multiplexer (e.g., tmux) by implementing `mux.Backend`.

## License

MIT
