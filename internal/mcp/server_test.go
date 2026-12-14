package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/daemon"
	"github.com/stianfro/agentbus/internal/mcp"
	"github.com/stianfro/agentbus/internal/protocol"
)

func TestMCPHandshakeAndTools(t *testing.T) {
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
	_, _ = c.Register(context.Background(), protocol.RegisterRequest{ID: "a1", Name: "agy-lead", Harness: protocol.HarnessAgy})
	_, _ = c.Register(context.Background(), protocol.RegisterRequest{ID: "a2", Name: "claude-impl", Harness: protocol.HarnessClaude})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_agents","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"send_message","arguments":{"to":"claude-impl","message":"ping from agy"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"read_messages","arguments":{"agent":"a2"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	mcpSrv := mcp.NewServer(c, mcp.Identity{AgentID: "a1", Name: "agy-lead", Harness: protocol.HarnessAgy})
	if err := mcpSrv.Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("expected 5 JSON-RPC responses (notification ignored), got %d:\n%s", len(lines), out.String())
	}

	// Verify initialize response.
	var initResp map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil {
		t.Fatalf("parse init resp: %v", err)
	}
	res := initResp["result"].(map[string]any)
	if res["protocolVersion"] != "2025-03-26" {
		t.Fatalf("unexpected protocolVersion: %v", res["protocolVersion"])
	}

	// Verify read_messages returned the sent payload.
	if !strings.Contains(lines[4], "ping from agy") {
		t.Fatalf("expected ping payload in read_messages response, got: %s", lines[4])
	}
}
