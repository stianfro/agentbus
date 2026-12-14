package mux

import (
	"context"

	"github.com/stianfro/agentbus/internal/protocol"
)

// PaneStatus is the live state of a terminal pane inspected via a multiplexer.
type PaneStatus struct {
	Alive   bool
	State   protocol.State
	Summary string
	App     string
	PID     int
	Cwd     string
}

// Backend abstracts a terminal multiplexer (such as Rex or tmux) used for
// agent auto-discovery, live state inspection, and safe idle wake-up nudges.
type Backend interface {
	Name() string
	// Available reports whether the multiplexer server is reachable.
	Available(ctx context.Context) bool
	// Discover enumerates terminal panes currently running recognized AI coding harnesses.
	Discover(ctx context.Context) ([]protocol.Agent, error)
	// Inspect returns the live state of a single pane.
	Inspect(ctx context.Context, loc protocol.MuxLocation) (PaneStatus, error)
	// Nudge sends a sanitized single-line doorbell prompt and presses Enter.
	Nudge(ctx context.Context, loc protocol.MuxLocation, line string) error
}
