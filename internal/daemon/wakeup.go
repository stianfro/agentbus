package daemon

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/stianfro/agentbus/internal/mux"
	"github.com/stianfro/agentbus/internal/protocol"
	"github.com/stianfro/agentbus/internal/store"
)

// WakeupConfig controls idle wake-up doorbell behavior.
type WakeupConfig struct {
	NudgeDelay    time.Duration // Debounce window before attempting a wake-up.
	RetryInterval time.Duration // How often to re-check busy/blocked targets with unread messages.
}

type wakeScheduler struct {
	store *store.Store
	mux   mux.Backend
	cfg   WakeupConfig

	mu     sync.Mutex
	timers map[string]*time.Timer
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func newWakeScheduler(st *store.Store, backend mux.Backend, cfg WakeupConfig) *wakeScheduler {
	if cfg.NudgeDelay <= 0 {
		cfg.NudgeDelay = 1500 * time.Millisecond
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = 4 * time.Second
	}
	return &wakeScheduler{
		store:  st,
		mux:    backend,
		cfg:    cfg,
		timers: make(map[string]*time.Timer),
		stopCh: make(chan struct{}),
	}
}

func (w *wakeScheduler) Start(ctx context.Context) {
	if w.mux == nil || w.mux.Name() == "none" {
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(w.cfg.RetryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.stopCh:
				return
			case <-ticker.C:
				for _, id := range w.store.AgentsWithUnnudged() {
					w.tryWake(ctx, id)
				}
			}
		}
	}()
}

func (w *wakeScheduler) Stop() {
	select {
	case <-w.stopCh:
	default:
		close(w.stopCh)
	}
	w.mu.Lock()
	for id, t := range w.timers {
		t.Stop()
		delete(w.timers, id)
	}
	w.mu.Unlock()
	w.wg.Wait()
}

// Schedule debounces a wake-up check for the given agent.
func (w *wakeScheduler) Schedule(ctx context.Context, agentID string) {
	if w.mux == nil || w.mux.Name() == "none" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if existing, ok := w.timers[agentID]; ok {
		existing.Reset(w.cfg.NudgeDelay)
		return
	}
	w.timers[agentID] = time.AfterFunc(w.cfg.NudgeDelay, func() {
		w.mu.Lock()
		delete(w.timers, agentID)
		w.mu.Unlock()
		w.tryWake(ctx, agentID)
	})
}

func (w *wakeScheduler) tryWake(ctx context.Context, agentID string) {
	agent, err := w.store.Get(agentID)
	if err != nil {
		return
	}
	if agent.Policy != protocol.PolicyAccept {
		return
	}
	if agent.Mux.BlockID == "" || agent.Mux.Backend != w.mux.Name() {
		return
	}

	pending := w.store.PendingUnnudged(agent.ID)
	if len(pending) == 0 {
		return
	}

	inspectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	status, err := w.mux.Inspect(inspectCtx, agent.Mux)
	cancel()
	if err != nil {
		w.store.Emit(protocol.Event{
			Type:   "wakeup_skipped",
			Agent:  &agent,
			Detail: fmt.Sprintf("inspect error: %v", err),
		})
		return
	}
	if !status.Alive {
		w.store.Deregister(agent.ID)
		return
	}

	// Update store with live state from mux.
	effectiveState := status.State
	if effectiveState == protocol.StateUnknown {
		effectiveState = agent.State
	}
	if status.State != "" && status.State != protocol.StateUnknown {
		_, _ = w.store.UpdateState(protocol.StateUpdateRequest{
			ID:      agent.ID,
			State:   status.State,
			Summary: status.Summary,
		})
	}

	// Only wake panes confirmed idle or done. Never interrupt working or blocked panes.
	if effectiveState != protocol.StateIdle && effectiveState != protocol.StateDone {
		w.store.Emit(protocol.Event{
			Type:   "wakeup_skipped",
			Agent:  &agent,
			Detail: fmt.Sprintf("pane state is %s", effectiveState),
		})
		return
	}

	// Re-check unread messages right before sending to avoid racing with a hook drain.
	pending = w.store.PendingUnnudged(agent.ID)
	if len(pending) == 0 {
		return
	}

	doorbell := formatDoorbell(pending)
	nudgeCtx, cancelNudge := context.WithTimeout(ctx, 5*time.Second)
	err = w.mux.Nudge(nudgeCtx, agent.Mux, doorbell)
	cancelNudge()
	if err != nil {
		w.store.Emit(protocol.Event{
			Type:   "wakeup_skipped",
			Agent:  &agent,
			Detail: fmt.Sprintf("nudge failed: %v", err),
		})
		return
	}

	ids := make([]string, len(pending))
	for i, m := range pending {
		ids[i] = m.ID
	}
	w.store.MarkNudged(agent.ID, ids)
	w.store.Emit(protocol.Event{
		Type:   "wakeup_sent",
		Agent:  &agent,
		Detail: doorbell,
	})
}

func formatDoorbell(msgs []protocol.Message) string {
	senders := make([]string, 0, len(msgs))
	seen := make(map[string]struct{}, len(msgs))
	for _, m := range msgs {
		name := sanitizeASCII(m.FromName)
		if name == "" {
			name = "peer"
		}
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			senders = append(senders, name)
		}
	}
	from := strings.Join(senders, ", ")
	if len(from) > 60 {
		from = from[:57] + "..."
	}
	if len(msgs) == 1 {
		return fmt.Sprintf("[agentbus] 1 unread message from %s (if not injected above, call read_messages or agentbus read)", from)
	}
	return fmt.Sprintf("[agentbus] %d unread messages from %s (if not injected above, call read_messages or agentbus read)", len(msgs), from)
}

func sanitizeASCII(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 32 && r <= 126 {
			b.WriteRune(r)
		}
	}
	return strings.TrimSpace(b.String())
}
