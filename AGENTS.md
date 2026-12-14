# AGENTS.md

Guidance for coding agents working on `agentbus`.

## Overview

`agentbus` is a single-binary, zero-dependency Go local messaging bus that lets different AI coding agent harnesses (`agy`, Claude Code, Codex, OpenCode) discover and message each other on the same machine over a Unix domain socket, with optional terminal multiplexer integration (Rex first-class) for auto-discovery and safe idle wake-ups.

## Design Invariants

- **Zero external Go dependencies:** Keep `go.mod` stdlib-only so `go install` and cross-compilation stay fast and self-contained.
- **Metadata only, never scrollback:** Multiplexer backends inspect pane/process/status metadata only; never capture or parse terminal screen/scrollback content.
- **Safe wake-ups (Inbox + Doorbell):** Full message payloads stay in the local bus. Multiplexer wake-ups send only a sanitized, single-line ASCII doorbell, and **only** when the target pane is confirmed `idle` or `done` — never when `working` or `blocked`.
- **Fail-open hooks:** `agentbus hook ...` runs on the critical path of agent turns. Keep startup fast (compiled binary, short timeouts) and exit `0` with empty valid output when the daemon is unreachable so hooks never block or break a harness.
- **Pluggable multiplexer layer:** Keep multiplexer logic behind `internal/mux.Backend` so headless (`--mux none`) and future backends (e.g. tmux) stay clean.
- **Public repo hygiene:** Never commit machine-specific paths, hostnames, credentials, or private account/org names in code, tests, docs, or commit messages.

## Repository Layout

- `cmd/agentbus/` — CLI entrypoint (`daemon`, `ls`, `send`, `read`, `register`, `policy`, `watch`, `mcp`, `hook`, `setup`, `version`)
- `internal/protocol/` — Wire types (`Agent`, `Message`, `Policy`, `State`, HTTP/UDS request/response structs)
- `internal/store/` — Thread-safe peer registry, target resolution, inbox queues, trust-zone rules, JSONL log, event fan-out
- `internal/mux/` — `Backend` interface, `Noop`, and `Rex` implementation (OSC 7501 `program_status`, parallel discovery, sanitized nudge)
- `internal/daemon/` — Unix-socket HTTP/JSON server, XDG paths, discovery loop, debounced wake-up scheduler
- `internal/client/` — HTTP-over-Unix-socket client
- `internal/mcp/` — Spec-compliant JSON-RPC 2.0 stdio MCP server (`list_agents`, `send_message`, `read_messages`)
- `internal/hooks/` — Harness hook adapters (`agy`, `claude`, `codex`) and `<agentbus_messages>` formatter
- `contrib/` — Drop-in systemd user unit, harness hook snippets, and OpenCode plugin
- `.github/workflows/` & `.goreleaser.yaml` — CI (`vet`, `-race` tests, Linux/macOS cross-compile) and tag-driven releases

## Commands

```sh
make test    # go test -race -count=1 -v ./...
make vet     # go vet ./...
make build   # CGO_ENABLED=0 static build with ldflags version into bin/agentbus
make install # installs to ~/.local/bin/agentbus (override with PREFIX=...)
```

Cross-compile check:

```sh
for t in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do
  GOOS="${t%/*}" GOARCH="${t#*/}" CGO_ENABLED=0 go build -o /dev/null ./cmd/agentbus
done
```

## Conventions

- Use Conventional Commits (`feat:`, `fix:`, `ci:`, `docs:`, `refactor:`, `test:`) — GoReleaser groups release notes by commit prefix.
- Run `make test` and `make vet` before committing any Go change.
- Keep tests deterministic and offline (inject fake `mux.Backend` or `mux.CmdRunner` rather than shelling out to a live multiplexer).
- Validate YAML changes with `yq` if editing `.goreleaser.yaml` or `.github/workflows/*.yml`.
- Releases are cut by pushing an annotated SemVer tag (`git tag -a vX.Y.Z -m "vX.Y.Z" && git push origin vX.Y.Z`).
