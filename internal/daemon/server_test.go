package daemon_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/daemon"
	"github.com/stianfro/agentbus/internal/mux"
	"github.com/stianfro/agentbus/internal/protocol"
)

type fakeMux struct {
	mu      sync.Mutex
	states  map[string]mux.PaneStatus
	nudges  []string
	nudgeCh chan string
}

func newFakeMux() *fakeMux {
	return &fakeMux{
		states:  make(map[string]mux.PaneStatus),
		nudgeCh: make(chan string, 10),
	}
}

func (f *fakeMux) Name() string                      { return "rex" }
func (f *fakeMux) Available(context.Context) bool    { return true }
func (f *fakeMux) Discover(context.Context) ([]protocol.Agent, error) {
	return nil, nil
}
func (f *fakeMux) Inspect(_ context.Context, loc protocol.MuxLocation) (mux.PaneStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.states[loc.BlockID]
	if !ok {
		return mux.PaneStatus{Alive: false}, nil
	}
	return st, nil
}
func (f *fakeMux) Nudge(_ context.Context, loc protocol.MuxLocation, line string) error {
	f.mu.Lock()
	f.nudges = append(f.nudges, loc.BlockID+":"+line)
	f.mu.Unlock()
	select {
	case f.nudgeCh <- line:
	default:
	}
	return nil
}

func TestDaemonEndToEndWakeupSafety(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "bus.sock")
	fm := newFakeMux()
	fm.states["blk:target"] = mux.PaneStatus{Alive: true, State: protocol.StateBlocked}

	srv, err := daemon.New(daemon.Config{
		SocketPath:       sock,
		StateDir:         t.TempDir(),
		Mux:              fm,
		DiscoverInterval: time.Hour,
		Wakeup: daemon.WakeupConfig{
			NudgeDelay:    40 * time.Millisecond,
			RetryInterval: 60 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() {
		_ = srv.Shutdown(context.Background())
	}()

	c := client.New(sock)
	ctx := context.Background()

	_, err = c.Register(ctx, protocol.RegisterRequest{
		ID:      "blk:sender",
		Name:    "agy-main",
		Harness: protocol.HarnessAgy,
	})
	if err != nil {
		t.Fatalf("register sender: %v", err)
	}
	_, err = c.Register(ctx, protocol.RegisterRequest{
		ID:      "blk:target",
		Name:    "claude-worker",
		Harness: protocol.HarnessClaude,
		Policy:  protocol.PolicyAccept,
		Mux:     protocol.MuxLocation{Backend: "rex", SessionID: "s1", BlockID: "blk:target"},
	})
	if err != nil {
		t.Fatalf("register target: %v", err)
	}

	resp, err := c.Send(ctx, protocol.SendRequest{
		FromID: "blk:sender",
		To:     "claude-worker",
		Body:   "Please run the integration tests.",
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if resp.Status != "wakeup_scheduled" {
		t.Fatalf("expected wakeup_scheduled, got %s", resp.Status)
	}

	// While target is BLOCKED, no nudge must ever be sent.
	select {
	case line := <-fm.nudgeCh:
		t.Fatalf("nudge was sent while pane was blocked: %q", line)
	case <-time.After(150 * time.Millisecond):
	}

	// Transition pane to IDLE -> retry loop should wake it exactly once.
	fm.mu.Lock()
	fm.states["blk:target"] = mux.PaneStatus{Alive: true, State: protocol.StateIdle}
	fm.mu.Unlock()

	select {
	case line := <-fm.nudgeCh:
		if line == "" {
			t.Fatal("empty doorbell")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected doorbell nudge once pane became idle")
	}

	// Must not double-nudge the same unread message.
	select {
	case line := <-fm.nudgeCh:
		t.Fatalf("unexpected duplicate nudge: %q", line)
	case <-time.After(150 * time.Millisecond):
	}

	// Target drains inbox and gets full message body.
	drained, err := c.Drain(ctx, "blk:target", false)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if len(drained.Messages) != 1 || drained.Messages[0].Body != "Please run the integration tests." {
		t.Fatalf("unexpected drained messages: %+v", drained.Messages)
	}
}
