package protocol

import "time"

// Harness identifies the agent CLI/runtime.
type Harness string

const (
	HarnessAgy      Harness = "agy"
	HarnessClaude   Harness = "claude"
	HarnessCodex    Harness = "codex"
	HarnessOpenCode Harness = "opencode"
	HarnessCustom   Harness = "custom"
)

// Policy controls how an agent receives incoming messages.
type Policy string

const (
	// PolicyAccept delivers via hooks/read AND wakes the agent when idle.
	PolicyAccept Policy = "accept"
	// PolicyPassive queues messages for hooks/read only; never injects keystrokes.
	PolicyPassive Policy = "passive"
	// PolicyRefuse rejects incoming messages immediately.
	PolicyRefuse Policy = "refuse"
)

// ValidPolicy reports whether p is a recognized inbound policy.
func ValidPolicy(p Policy) bool {
	return p == PolicyAccept || p == PolicyPassive || p == PolicyRefuse
}

// State represents an agent's execution state (aligned with OSC 7501).
type State string

const (
	StateIdle    State = "idle"
	StateWorking State = "working"
	StateBlocked State = "blocked"
	StateDone    State = "done"
	StateError   State = "error"
	StateUnknown State = "unknown"
)

// MuxLocation links an agent to a terminal multiplexer pane (e.g. Rex).
type MuxLocation struct {
	Backend      string `json:"backend,omitempty"`
	SessionID    string `json:"session_id,omitempty"`
	SessionLabel string `json:"session_label,omitempty"`
	WindowID     string `json:"window_id,omitempty"`
	WindowLabel  string `json:"window_label,omitempty"`
	BlockID      string `json:"block_id,omitempty"`
}

// Agent describes a registered or discovered agent session on the bus.
type Agent struct {
	ID           string      `json:"id"`
	Name         string      `json:"name"`
	Harness      Harness     `json:"harness"`
	Cwd          string      `json:"cwd,omitempty"`
	Zone         string      `json:"zone,omitempty"`
	Policy       Policy      `json:"policy"`
	State        State       `json:"state"`
	Summary      string      `json:"summary,omitempty"`
	SessionRef   string      `json:"session_ref,omitempty"`
	PID          int         `json:"pid,omitempty"`
	Mux          MuxLocation `json:"mux,omitempty"`
	Discovered   bool        `json:"discovered,omitempty"`
	UnreadCount  int         `json:"unread_count"`
	RegisteredAt time.Time   `json:"registered_at"`
	LastSeenAt   time.Time   `json:"last_seen_at"`
}

// Message is a plain-text message sent between agents.
type Message struct {
	ID          string     `json:"id"`
	FromID      string     `json:"from_id"`
	FromName    string     `json:"from_name"`
	FromHarness Harness    `json:"from_harness,omitempty"`
	FromZone    string     `json:"from_zone,omitempty"`
	ToID        string     `json:"to_id"`
	ToName      string     `json:"to_name"`
	Body        string     `json:"body"`
	ReplyTo     string     `json:"reply_to,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	NudgedAt    *time.Time `json:"nudged_at,omitempty"`
}

// RegisterRequest registers or updates an agent on the bus.
type RegisterRequest struct {
	ID         string      `json:"id,omitempty"`
	Name       string      `json:"name,omitempty"`
	Harness    Harness     `json:"harness,omitempty"`
	Cwd        string      `json:"cwd,omitempty"`
	Zone       string      `json:"zone,omitempty"`
	Policy     Policy      `json:"policy,omitempty"`
	State      State       `json:"state,omitempty"`
	Summary    string      `json:"summary,omitempty"`
	SessionRef string      `json:"session_ref,omitempty"`
	PID        int         `json:"pid,omitempty"`
	Mux        MuxLocation `json:"mux,omitempty"`
}

// StateUpdateRequest updates an agent's live state and/or policy.
type StateUpdateRequest struct {
	ID      string `json:"id"`
	State   State  `json:"state,omitempty"`
	Summary string `json:"summary,omitempty"`
	Policy  Policy `json:"policy,omitempty"`
}

// SendRequest sends a plain-text message to a target agent.
type SendRequest struct {
	FromID      string  `json:"from_id,omitempty"`
	FromName    string  `json:"from_name,omitempty"`
	FromHarness Harness `json:"from_harness,omitempty"`
	FromZone    string  `json:"from_zone,omitempty"`
	To          string  `json:"to"`
	Body        string  `json:"body"`
	ReplyTo     string  `json:"reply_to,omitempty"`
}

// SendResponse returns the queued message and delivery status.
type SendResponse struct {
	Message Message `json:"message"`
	Status  string  `json:"status"` // "queued" or "wakeup_scheduled"
}

// DrainResponse returns messages from an agent's inbox.
type DrainResponse struct {
	AgentID  string    `json:"agent_id"`
	Messages []Message `json:"messages"`
}

// ListAgentsResponse lists active agents.
type ListAgentsResponse struct {
	Agents []Agent `json:"agents"`
}

// Event is streamed by the watch endpoint (NDJSON).
type Event struct {
	Type      string    `json:"type"` // "agent_registered", "agent_removed", "message_sent", "message_delivered", "wakeup_sent", "wakeup_skipped"
	Timestamp time.Time `json:"timestamp"`
	Agent     *Agent    `json:"agent,omitempty"`
	Message   *Message  `json:"message,omitempty"`
	Detail    string    `json:"detail,omitempty"`
}

// ErrorResponse is returned on HTTP 4xx/5xx responses.
type ErrorResponse struct {
	Error string `json:"error"`
}
