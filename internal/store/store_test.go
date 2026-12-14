package store

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/stianfro/agentbus/internal/protocol"
)

func TestRegisterResolveSendDrain(t *testing.T) {
	dir := t.TempDir()
	st, err := New(Config{
		StateDir:      dir,
		DefaultPolicy: protocol.PolicyAccept,
		DenyZones:     []ZoneRule{{From: "restricted", To: "default"}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	a1 := st.Register(protocol.RegisterRequest{
		ID:      "block:aaa111",
		Name:    "dev/agy",
		Harness: protocol.HarnessAgy,
		Cwd:     "/repo/a",
		Zone:    "default",
	})
	a2 := st.Register(protocol.RegisterRequest{
		ID:      "block:bbb222",
		Name:    "workers/claude-api",
		Harness: protocol.HarnessClaude,
		Cwd:     "/repo/b",
		Zone:    "restricted",
	})

	// Resolve by exact ID, name, suffix, and unique substring.
	for _, ref := range []string{"block:bbb222", "workers/claude-api", "claude-api", "bbb222", "api"} {
		got, err := st.Get(ref)
		if err != nil {
			t.Fatalf("Get(%q): %v", ref, err)
		}
		if got.ID != a2.ID {
			t.Fatalf("Get(%q) = %s, want %s", ref, got.ID, a2.ID)
		}
	}

	// Send default -> restricted (allowed).
	msg, target, err := st.Send(protocol.SendRequest{
		FromID: a1.ID,
		To:     "claude-api",
		Body:   "Schema migration finished.",
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if target.ID != a2.ID || msg.FromName != "dev/agy" || msg.ID != "msg-000001" {
		t.Fatalf("unexpected msg/target: %+v / %+v", msg, target)
	}

	// Peek leaves message unread.
	_, peeked, err := st.Drain(a2.ID, true)
	if err != nil || len(peeked) != 1 || peeked[0].DeliveredAt != nil {
		t.Fatalf("peek failed: %+v, err=%v", peeked, err)
	}

	// Drain marks delivered and empties inbox.
	_, drained, err := st.Drain(a2.ID, false)
	if err != nil || len(drained) != 1 || drained[0].DeliveredAt == nil {
		t.Fatalf("drain failed: %+v, err=%v", drained, err)
	}
	_, again, _ := st.Drain(a2.ID, false)
	if len(again) != 0 {
		t.Fatalf("expected empty inbox after drain, got %d", len(again))
	}

	// Restricted -> default should be denied by zone rule.
	_, _, err = st.Send(protocol.SendRequest{
		FromID: a2.ID,
		To:     a1.ID,
		Body:   "blocked payload",
	})
	if !errors.Is(err, ErrZoneDenied) {
		t.Fatalf("expected ErrZoneDenied, got %v", err)
	}

	// Verify message sequence resumes cleanly from JSONL log on restart.
	st2, err := New(Config{StateDir: filepath.Clean(dir)})
	if err != nil {
		t.Fatalf("reload store: %v", err)
	}
	st2.Register(protocol.RegisterRequest{ID: "x", Name: "x"})
	msg2, _, err := st2.Send(protocol.SendRequest{To: "x", Body: "after restart"})
	if err != nil {
		t.Fatalf("Send after reload: %v", err)
	}
	if msg2.ID != "msg-000002" {
		t.Fatalf("expected msg-000002 after reload, got %s", msg2.ID)
	}
}

func TestPolicyRefuseAndAmbiguity(t *testing.T) {
	st, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	st.Register(protocol.RegisterRequest{ID: "1", Name: "team/worker-a", Policy: protocol.PolicyRefuse})
	st.Register(protocol.RegisterRequest{ID: "2", Name: "team/worker-b", Policy: protocol.PolicyAccept})

	if _, _, err := st.Send(protocol.SendRequest{To: "worker-a", Body: "hi"}); !errors.Is(err, ErrRefused) {
		t.Fatalf("expected ErrRefused, got %v", err)
	}
	if _, _, err := st.Send(protocol.SendRequest{To: "worker", Body: "hi"}); !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("expected ErrAmbiguous, got %v", err)
	}
}

func TestMergeDiscoveredPreservesExplicitConfigAndPrunesGone(t *testing.T) {
	st, _ := New(Config{})
	st.Register(protocol.RegisterRequest{
		ID:     "block:1",
		Name:   "my-custom-name",
		Zone:   "trusted",
		Policy: protocol.PolicyPassive,
		Mux:    protocol.MuxLocation{Backend: "rex", BlockID: "block:1"},
	})

	st.MergeDiscovered("rex", []protocol.Agent{
		{
			ID:      "block:1",
			Name:    "dev/agy",
			Harness: protocol.HarnessAgy,
			State:   protocol.StateWorking,
			Summary: "Researching",
			Mux:     protocol.MuxLocation{Backend: "rex", SessionLabel: "dev", BlockID: "block:1"},
		},
		{
			ID:      "block:2",
			Name:    "workers/claude",
			Harness: protocol.HarnessClaude,
			State:   protocol.StateIdle,
			Mux:     protocol.MuxLocation{Backend: "rex", SessionLabel: "workers", BlockID: "block:2"},
		},
	})

	a1, err := st.Get("block:1")
	if err != nil {
		t.Fatalf("Get block:1: %v", err)
	}
	if a1.Name != "my-custom-name" || a1.Policy != protocol.PolicyPassive || a1.Zone != "trusted" {
		t.Fatalf("explicit fields overwritten: %+v", a1)
	}
	if a1.State != protocol.StateWorking || a1.Summary != "Researching" || a1.Harness != protocol.HarnessAgy {
		t.Fatalf("discovered live state not merged: %+v", a1)
	}

	// Next poll drops block:2 -> should be removed.
	st.MergeDiscovered("rex", []protocol.Agent{
		{ID: "block:1", Mux: protocol.MuxLocation{Backend: "rex", BlockID: "block:1"}},
	})
	if _, err := st.Get("block:2"); !errors.Is(err, ErrAgentNotFound) {
		t.Fatalf("expected block:2 to be pruned, got err=%v", err)
	}
}
