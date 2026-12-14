package mux

import (
	"context"
	"strings"
	"testing"

	"github.com/stianfro/agentbus/internal/protocol"
)

func TestRexDiscoverAndStateAggregation(t *testing.T) {
	var calls [][]string
	r := &Rex{
		Binary: "rex",
		Run: func(_ context.Context, args ...string) ([]byte, error) {
			calls = append(calls, args)
			cmd := strings.Join(args, " ")
			switch cmd {
			case "ls --json":
				return []byte(`{"sessions":[{"session_id":"session:1","label":"dev"}]}`), nil
			case "window ls -s session:1 --json":
				return []byte(`{
					"session_id":"session:1","label":"dev",
					"windows":[
						{"window_id":"win:1","label":"api","layers":[{"blocks":[
							{"block_id":"blk:agy","label":"shell","creator_name":"com.superlogical.terminal"},
							{"block_id":"blk:bash","label":"shell","creator_name":"com.superlogical.terminal"},
							{"block_id":"blk:tun","label":"fwd","creator_name":"com.superlogical.tunnel"}
						]}]}
					]
				}`), nil
			case "block call -s session:1 -b blk:agy program_status":
				return []byte(`{"records":[
					{"state":"working","app":"antigravity","effective_app":"antigravity","msg":"Building agentbus","owner":{"pid":123,"name":"agy"}},
					{"state":"blocked","app":"antigravity","msg":"Permission needed"}
				]}`), nil
			case "block call -s session:1 -b blk:agy process":
				return []byte(`{"last_exit":null,"foreground":{"pid":123,"name":"agy","cwd":"/workspace/project"}}`), nil
			case "block call -s session:1 -b blk:bash program_status":
				return []byte(`{"records":[]}`), nil
			case "block call -s session:1 -b blk:bash process":
				return []byte(`{"last_exit":null,"foreground":{"pid":456,"name":"fish","cwd":"/workspace"}}`), nil
			default:
				return []byte(`{}`), nil
			}
		},
	}

	agents, err := r.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent (ignoring plain shell & tunnel), got %d: %+v", len(agents), agents)
	}
	a := agents[0]
	if a.Harness != protocol.HarnessAgy || a.Name != "dev/api" {
		t.Fatalf("unexpected agent metadata: %+v", a)
	}
	// Blocked must take precedence over working for nudge safety.
	if a.State != protocol.StateBlocked {
		t.Fatalf("expected StateBlocked, got %s", a.State)
	}
	if a.Cwd != "/workspace/project" || a.PID != 123 {
		t.Fatalf("unexpected cwd/pid: %+v", a)
	}
}

func TestRexNudgeSanitizesAndPressesEnter(t *testing.T) {
	var sent [][]string
	r := &Rex{
		Binary:     "rex",
		NudgePause: 0,
		Run: func(_ context.Context, args ...string) ([]byte, error) {
			sent = append(sent, args)
			return nil, nil
		},
	}

	loc := protocol.MuxLocation{Backend: "rex", SessionID: "session:1", BlockID: "blk:1"}
	if err := r.Nudge(context.Background(), loc, "hello\nworld\x07\tcheck"); err != nil {
		t.Fatalf("Nudge: %v", err)
	}
	if len(sent) != 2 {
		t.Fatalf("expected 2 rex calls (send + send-key), got %d", len(sent))
	}
	gotText := sent[0][len(sent[0])-1]
	if strings.ContainsAny(gotText, "\n\r\x07") {
		t.Fatalf("doorbell not sanitized: %q", gotText)
	}
	if gotText != "hello world check" {
		t.Fatalf("got %q, want %q", gotText, "hello world check")
	}
	if strings.Join(sent[1], " ") != "send-key -s session:1 -b blk:1 enter" {
		t.Fatalf("unexpected send-key call: %v", sent[1])
	}
}
