package mux

import (
	"context"
	"errors"

	"github.com/stianfro/agentbus/internal/protocol"
)

// Noop is a Backend used when no terminal multiplexer is configured.
type Noop struct{}

func (Noop) Name() string                      { return "none" }
func (Noop) Available(context.Context) bool    { return false }
func (Noop) Discover(context.Context) ([]protocol.Agent, error) {
	return nil, nil
}
func (Noop) Inspect(context.Context, protocol.MuxLocation) (PaneStatus, error) {
	return PaneStatus{Alive: true, State: protocol.StateUnknown}, nil
}
func (Noop) Nudge(context.Context, protocol.MuxLocation, string) error {
	return errors.New("no multiplexer backend configured for idle wake-up")
}
