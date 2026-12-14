package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stianfro/agentbus/internal/protocol"
)

var (
	ErrAgentNotFound = errors.New("agent not found")
	ErrAmbiguous     = errors.New("ambiguous agent target")
	ErrRefused       = errors.New("target agent refuses inbound messages")
	ErrZoneDenied    = errors.New("cross-zone message denied by policy")
)

// ZoneRule denies messages from SourceZone to TargetZone (case-insensitive; "*" matches any).
type ZoneRule struct {
	From string
	To   string
}

// Config configures a Store.
type Config struct {
	StateDir      string // Optional directory for JSONL message log.
	DefaultPolicy protocol.Policy
	DenyZones     []ZoneRule
}

// Store holds active agents, queued messages, and event subscribers.
type Store struct {
	mu            sync.RWMutex
	agents        map[string]*protocol.Agent
	inboxes       map[string][]*protocol.Message
	msgByID       map[string]*protocol.Message
	nextMsgSeq    uint64
	defaultPolicy protocol.Policy
	denyZones     []ZoneRule
	logPath       string

	subMu sync.Mutex
	subs  map[int]chan protocol.Event
	subID int
}

// New creates a new Store.
func New(cfg Config) (*Store, error) {
	dp := cfg.DefaultPolicy
	if dp == "" {
		dp = protocol.PolicyAccept
	}
	s := &Store{
		agents:        make(map[string]*protocol.Agent),
		inboxes:       make(map[string][]*protocol.Message),
		msgByID:       make(map[string]*protocol.Message),
		defaultPolicy: dp,
		denyZones:     cfg.DenyZones,
		subs:          make(map[int]chan protocol.Event),
	}
	if cfg.StateDir != "" {
		if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
			return nil, fmt.Errorf("create state dir: %w", err)
		}
		s.logPath = filepath.Join(cfg.StateDir, "messages.jsonl")
		if err := s.loadLog(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) loadLog() error {
	f, err := os.Open(s.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open message log: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var m protocol.Message
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue
		}
		var seq uint64
		if _, err := fmt.Sscanf(m.ID, "msg-%d", &seq); err == nil && seq > s.nextMsgSeq {
			s.nextMsgSeq = seq
		}
		cp := m
		s.msgByID[cp.ID] = &cp
	}
	return scanner.Err()
}

func (s *Store) appendLogLocked(m protocol.Message) {
	if s.logPath == "" {
		return
	}
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(data, '\n'))
}

// Subscribe returns a channel receiving bus events and an unsubscribe function.
func (s *Store) Subscribe() (<-chan protocol.Event, func()) {
	ch := make(chan protocol.Event, 64)
	s.subMu.Lock()
	s.subID++
	id := s.subID
	s.subs[id] = ch
	s.subMu.Unlock()

	return ch, func() {
		s.subMu.Lock()
		if c, ok := s.subs[id]; ok {
			delete(s.subs, id)
			close(c)
		}
		s.subMu.Unlock()
	}
}

// Emit publishes an event to all active subscribers without blocking.
func (s *Store) Emit(ev protocol.Event) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	s.subMu.Lock()
	for _, ch := range s.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	s.subMu.Unlock()
}

// Register creates or updates an agent entry.
func (s *Store) Register(req protocol.RegisterRequest) protocol.Agent {
	now := time.Now().UTC()

	id := strings.TrimSpace(req.ID)
	if id == "" && req.Mux.BlockID != "" {
		id = req.Mux.BlockID
	}
	if id == "" && req.SessionRef != "" {
		id = req.SessionRef
	}
	if id == "" {
		id = fmt.Sprintf("agent-%d", now.UnixNano())
	}

	s.mu.Lock()
	existing, exists := s.agents[id]
	var a *protocol.Agent
	if exists {
		a = existing
	} else {
		a = &protocol.Agent{
			ID:           id,
			Policy:       s.defaultPolicy,
			State:        protocol.StateUnknown,
			RegisteredAt: now,
		}
		s.agents[id] = a
	}

	if req.Name != "" {
		a.Name = req.Name
	} else if a.Name == "" {
		a.Name = defaultAgentName(id, req.Harness, req.Mux, req.Cwd)
	}
	if req.Harness != "" {
		a.Harness = req.Harness
	} else if a.Harness == "" {
		a.Harness = protocol.HarnessCustom
	}
	if req.Cwd != "" {
		a.Cwd = req.Cwd
	}
	if req.Zone != "" {
		a.Zone = req.Zone
	}
	if protocol.ValidPolicy(req.Policy) {
		a.Policy = req.Policy
	}
	if req.State != "" {
		a.State = req.State
	}
	if req.Summary != "" {
		a.Summary = req.Summary
	}
	if req.SessionRef != "" {
		a.SessionRef = req.SessionRef
	}
	if req.PID > 0 {
		a.PID = req.PID
	}
	mergeMux(&a.Mux, req.Mux)
	a.Discovered = false
	a.LastSeenAt = now
	a.UnreadCount = s.unreadCountLocked(id)

	snap := *a
	s.mu.Unlock()

	if !exists {
		s.Emit(protocol.Event{
			Type:  "agent_registered",
			Agent: &snap,
		})
	}
	return snap
}

func mergeMux(dst *protocol.MuxLocation, src protocol.MuxLocation) {
	if src.Backend != "" {
		dst.Backend = src.Backend
	}
	if src.SessionID != "" {
		dst.SessionID = src.SessionID
	}
	if src.SessionLabel != "" {
		dst.SessionLabel = src.SessionLabel
	}
	if src.WindowID != "" {
		dst.WindowID = src.WindowID
	}
	if src.WindowLabel != "" {
		dst.WindowLabel = src.WindowLabel
	}
	if src.BlockID != "" {
		dst.BlockID = src.BlockID
	}
}

func defaultAgentName(id string, harness protocol.Harness, mux protocol.MuxLocation, cwd string) string {
	if mux.SessionLabel != "" && mux.WindowLabel != "" && !strings.HasPrefix(mux.WindowLabel, "Window ") {
		return mux.SessionLabel + "/" + mux.WindowLabel
	}
	if mux.SessionLabel != "" && harness != "" {
		return mux.SessionLabel + "/" + string(harness)
	}
	if cwd != "" && harness != "" {
		return string(harness) + ":" + filepath.Base(cwd)
	}
	if harness != "" {
		return string(harness) + "-" + shortID(id)
	}
	return shortID(id)
}

func shortID(id string) string {
	if idx := strings.LastIndex(id, "-"); idx != -1 && len(id)-idx-1 >= 6 {
		return id[len(id)-6:]
	}
	if len(id) > 8 {
		return id[len(id)-8:]
	}
	return id
}

// UpdateState updates an agent's state, summary, or policy.
func (s *Store) UpdateState(req protocol.StateUpdateRequest) (protocol.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	a, err := s.resolveLocked(req.ID)
	if err != nil {
		return protocol.Agent{}, err
	}
	if req.State != "" {
		a.State = req.State
	}
	if req.Summary != "" {
		a.Summary = req.Summary
	}
	if req.Policy != "" {
		if !protocol.ValidPolicy(req.Policy) {
			return protocol.Agent{}, fmt.Errorf("invalid policy %q (must be accept, passive, or refuse)", req.Policy)
		}
		a.Policy = req.Policy
	}
	a.LastSeenAt = time.Now().UTC()
	a.UnreadCount = s.unreadCountLocked(a.ID)
	return *a, nil
}

// Deregister removes an agent from the active registry.
func (s *Store) Deregister(id string) bool {
	s.mu.Lock()
	a, ok := s.agents[id]
	var snap protocol.Agent
	if ok {
		snap = *a
		delete(s.agents, id)
	}
	s.mu.Unlock()

	if ok {
		s.Emit(protocol.Event{
			Type:  "agent_removed",
			Agent: &snap,
		})
	}
	return ok
}

// MergeDiscovered reconciles agents discovered by a terminal multiplexer backend.
// Live discovered agents are added or updated; agents tied to that backend whose
// blocks no longer exist are removed.
func (s *Store) MergeDiscovered(backend string, found []protocol.Agent) {
	now := time.Now().UTC()
	seen := make(map[string]struct{}, len(found))
	var added []protocol.Agent
	var removed []protocol.Agent

	s.mu.Lock()
	for _, f := range found {
		id := f.ID
		if id == "" {
			id = f.Mux.BlockID
		}
		if id == "" {
			continue
		}
		seen[id] = struct{}{}

		if existing, ok := s.agents[id]; ok {
			mergeMux(&existing.Mux, f.Mux)
			if f.Harness != "" && (existing.Harness == "" || existing.Harness == protocol.HarnessCustom) {
				existing.Harness = f.Harness
			}
			if f.State != "" && f.State != protocol.StateUnknown {
				existing.State = f.State
			}
			if f.Summary != "" {
				existing.Summary = f.Summary
			}
			if f.Cwd != "" {
				existing.Cwd = f.Cwd
			}
			if f.PID > 0 {
				existing.PID = f.PID
			}
			// Refresh default auto-generated name if window label improved.
			if existing.Discovered && f.Name != "" {
				existing.Name = f.Name
			}
			existing.LastSeenAt = now
			existing.UnreadCount = s.unreadCountLocked(id)
			continue
		}

		cp := f
		cp.ID = id
		if cp.Name == "" {
			cp.Name = defaultAgentName(id, cp.Harness, cp.Mux, cp.Cwd)
		}
		if cp.Policy == "" {
			cp.Policy = s.defaultPolicy
		}
		if cp.State == "" {
			cp.State = protocol.StateUnknown
		}
		cp.Discovered = true
		cp.RegisteredAt = now
		cp.LastSeenAt = now
		cp.UnreadCount = s.unreadCountLocked(id)
		s.agents[id] = &cp
		added = append(added, cp)
	}

	// Remove agents belonging to this mux backend whose block disappeared.
	for id, a := range s.agents {
		if a.Mux.Backend != backend || a.Mux.BlockID == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			removed = append(removed, *a)
			delete(s.agents, id)
		}
	}
	s.mu.Unlock()

	for i := range added {
		a := added[i]
		s.Emit(protocol.Event{Type: "agent_registered", Agent: &a})
	}
	for i := range removed {
		a := removed[i]
		s.Emit(protocol.Event{Type: "agent_removed", Agent: &a})
	}
}

// Get returns a snapshot of an agent resolved by ID, name, or unique suffix.
func (s *Store) Get(ref string) (protocol.Agent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	a, err := s.resolveLocked(ref)
	if err != nil {
		return protocol.Agent{}, err
	}
	cp := *a
	cp.UnreadCount = s.unreadCountLocked(a.ID)
	return cp, nil
}

// List returns all active agents sorted by name, then ID.
func (s *Store) List() []protocol.Agent {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]protocol.Agent, 0, len(s.agents))
	for _, a := range s.agents {
		cp := *a
		cp.UnreadCount = s.unreadCountLocked(a.ID)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Send queues a plain-text message for the resolved target agent.
func (s *Store) Send(req protocol.SendRequest) (protocol.Message, protocol.Agent, error) {
	body := strings.TrimSpace(req.Body)
	if body == "" {
		return protocol.Message{}, protocol.Agent{}, errors.New("message body is empty")
	}

	s.mu.Lock()
	target, err := s.resolveLocked(req.To)
	if err != nil {
		s.mu.Unlock()
		return protocol.Message{}, protocol.Agent{}, err
	}

	if target.Policy == protocol.PolicyRefuse {
		s.mu.Unlock()
		return protocol.Message{}, *target, fmt.Errorf("%w: %s (%s)", ErrRefused, target.Name, target.ID)
	}

	fromID := req.FromID
	fromName := req.FromName
	fromHarness := req.FromHarness
	fromZone := req.FromZone
	if fromID != "" {
		if sender, ok := s.agents[fromID]; ok {
			if fromName == "" {
				fromName = sender.Name
			}
			if (fromHarness == "" || fromHarness == protocol.HarnessCustom) && sender.Harness != "" {
				fromHarness = sender.Harness
			}
			if fromZone == "" {
				fromZone = sender.Zone
			}
		}
	}
	if fromName == "" {
		if fromID != "" {
			fromName = fromID
		} else {
			fromName = "external"
		}
	}

	if s.isZoneDeniedLocked(fromZone, target.Zone) {
		s.mu.Unlock()
		return protocol.Message{}, *target, fmt.Errorf("%w: %s -> %s", ErrZoneDenied, fromZone, target.Zone)
	}

	s.nextMsgSeq++
	msg := &protocol.Message{
		ID:          fmt.Sprintf("msg-%06d", s.nextMsgSeq),
		FromID:      fromID,
		FromName:    fromName,
		FromHarness: fromHarness,
		FromZone:    fromZone,
		ToID:        target.ID,
		ToName:      target.Name,
		Body:        body,
		ReplyTo:     req.ReplyTo,
		CreatedAt:   time.Now().UTC(),
	}

	s.inboxes[target.ID] = append(s.inboxes[target.ID], msg)
	s.msgByID[msg.ID] = msg
	s.appendLogLocked(*msg)

	targetSnap := *target
	targetSnap.UnreadCount = s.unreadCountLocked(target.ID)
	msgSnap := *msg
	s.mu.Unlock()

	s.Emit(protocol.Event{
		Type:    "message_sent",
		Message: &msgSnap,
	})
	return msgSnap, targetSnap, nil
}

// Drain returns all unread messages for an agent. If peek is false, they are marked delivered.
func (s *Store) Drain(ref string, peek bool) (string, []protocol.Message, error) {
	s.mu.Lock()
	targetID := ref
	if a, err := s.resolveLocked(ref); err == nil {
		targetID = a.ID
		a.LastSeenAt = time.Now().UTC()
	}

	queue := s.inboxes[targetID]
	now := time.Now().UTC()
	var out []protocol.Message
	for _, m := range queue {
		if m.DeliveredAt != nil {
			continue
		}
		if !peek {
			t := now
			m.DeliveredAt = &t
		}
		out = append(out, *m)
	}
	if !peek && len(out) > 0 {
		// Prune delivered messages from active inbox slice (history remains in msgByID/log).
		s.inboxes[targetID] = nil
	}
	s.mu.Unlock()

	if !peek {
		for i := range out {
			m := out[i]
			s.Emit(protocol.Event{
				Type:    "message_delivered",
				Message: &m,
			})
		}
	}
	return targetID, out, nil
}

// PendingUnnudged returns unread messages for an agent that have not yet triggered a doorbell nudge.
func (s *Store) PendingUnnudged(agentID string) []protocol.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []protocol.Message
	for _, m := range s.inboxes[agentID] {
		if m.DeliveredAt == nil && m.NudgedAt == nil {
			out = append(out, *m)
		}
	}
	return out
}

// MarkNudged stamps NudgedAt on the given message IDs for an agent.
func (s *Store) MarkNudged(agentID string, msgIDs []string) {
	set := make(map[string]struct{}, len(msgIDs))
	for _, id := range msgIDs {
		set[id] = struct{}{}
	}
	now := time.Now().UTC()
	s.mu.Lock()
	for _, m := range s.inboxes[agentID] {
		if _, ok := set[m.ID]; ok && m.NudgedAt == nil {
			t := now
			m.NudgedAt = &t
		}
	}
	s.mu.Unlock()
}

// AgentsWithUnnudged returns IDs of agents that currently have unread, un-nudged messages.
func (s *Store) AgentsWithUnnudged() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var ids []string
	for id, msgs := range s.inboxes {
		for _, m := range msgs {
			if m.DeliveredAt == nil && m.NudgedAt == nil {
				ids = append(ids, id)
				break
			}
		}
	}
	return ids
}

func (s *Store) unreadCountLocked(agentID string) int {
	n := 0
	for _, m := range s.inboxes[agentID] {
		if m.DeliveredAt == nil {
			n++
		}
	}
	return n
}

func (s *Store) isZoneDeniedLocked(fromZone, toZone string) bool {
	fz := strings.ToLower(strings.TrimSpace(fromZone))
	tz := strings.ToLower(strings.TrimSpace(toZone))
	for _, r := range s.denyZones {
		rf := strings.ToLower(strings.TrimSpace(r.From))
		rt := strings.ToLower(strings.TrimSpace(r.To))
		matchFrom := rf == "*" || (rf != "" && rf == fz)
		matchTo := rt == "*" || (rt != "" && rt == tz)
		if matchFrom && matchTo {
			return true
		}
	}
	return false
}

func (s *Store) resolveLocked(ref string) (*protocol.Agent, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil, ErrAgentNotFound
	}
	// 1. Exact ID match
	if a, ok := s.agents[ref]; ok {
		return a, nil
	}
	lower := strings.ToLower(ref)

	// 2. Exact BlockID, SessionRef, or case-insensitive Name match
	var exact []*protocol.Agent
	for _, a := range s.agents {
		if a.Mux.BlockID == ref || a.SessionRef == ref || strings.ToLower(a.Name) == lower {
			exact = append(exact, a)
		}
	}
	if len(exact) == 1 {
		return exact[0], nil
	}
	if len(exact) > 1 {
		return nil, ambiguousErr(ref, exact)
	}

	// 3. Suffix match on ID or "/<name>"
	var suffix []*protocol.Agent
	for _, a := range s.agents {
		if strings.HasSuffix(strings.ToLower(a.ID), lower) ||
			strings.HasSuffix(strings.ToLower(a.Name), "/"+lower) ||
			strings.HasSuffix(strings.ToLower(a.Name), ":"+lower) {
			suffix = append(suffix, a)
		}
	}
	if len(suffix) == 1 {
		return suffix[0], nil
	}
	if len(suffix) > 1 {
		return nil, ambiguousErr(ref, suffix)
	}

	// 4. Substring match on Name
	var substr []*protocol.Agent
	for _, a := range s.agents {
		if strings.Contains(strings.ToLower(a.Name), lower) {
			substr = append(substr, a)
		}
	}
	if len(substr) == 1 {
		return substr[0], nil
	}
	if len(substr) > 1 {
		return nil, ambiguousErr(ref, substr)
	}

	return nil, fmt.Errorf("%w: %q", ErrAgentNotFound, ref)
}

func ambiguousErr(ref string, candidates []*protocol.Agent) error {
	names := make([]string, 0, len(candidates))
	for _, c := range candidates {
		names = append(names, fmt.Sprintf("%s (%s)", c.Name, c.ID))
	}
	sort.Strings(names)
	return fmt.Errorf("%w: %q matches %s", ErrAmbiguous, ref, strings.Join(names, ", "))
}
