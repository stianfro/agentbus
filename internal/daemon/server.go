package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/stianfro/agentbus/internal/mux"
	"github.com/stianfro/agentbus/internal/protocol"
	"github.com/stianfro/agentbus/internal/store"
)

// Config configures the agentbus daemon.
type Config struct {
	SocketPath       string
	StateDir         string
	DefaultPolicy    protocol.Policy
	DenyZones        []store.ZoneRule
	Mux              mux.Backend
	DiscoverInterval time.Duration
	Wakeup           WakeupConfig
}

// Server is the local agentbus HTTP-over-Unix-socket daemon.
type Server struct {
	cfg      Config
	store    *store.Store
	mux      mux.Backend
	wake     *wakeScheduler
	httpSrv  *http.Server
	listener net.Listener

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a new daemon Server.
func New(cfg Config) (*Server, error) {
	if cfg.SocketPath == "" {
		cfg.SocketPath = DefaultSocketPath()
	}
	if cfg.Mux == nil {
		cfg.Mux = mux.Noop{}
	}
	if cfg.DiscoverInterval <= 0 {
		cfg.DiscoverInterval = 5 * time.Second
	}

	st, err := store.New(store.Config{
		StateDir:      cfg.StateDir,
		DefaultPolicy: cfg.DefaultPolicy,
		DenyZones:     cfg.DenyZones,
	})
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:    cfg,
		store:  st,
		mux:    cfg.Mux,
		wake:   newWakeScheduler(st, cfg.Mux, cfg.Wakeup),
		ctx:    ctx,
		cancel: cancel,
	}

	r := http.NewServeMux()
	r.HandleFunc("GET /v1/health", s.handleHealth)
	r.HandleFunc("GET /v1/agents", s.handleListAgents)
	r.HandleFunc("POST /v1/agents/register", s.handleRegister)
	r.HandleFunc("POST /v1/agents/state", s.handleState)
	r.HandleFunc("DELETE /v1/agents/{id}", s.handleDeregister)
	r.HandleFunc("POST /v1/agents/{id}/drain", s.handleDrain)
	r.HandleFunc("POST /v1/messages", s.handleSend)
	r.HandleFunc("GET /v1/events", s.handleEvents)

	s.httpSrv = &http.Server{
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// Store returns the underlying Store (useful for tests).
func (s *Server) Store() *store.Store { return s.store }

// SocketPath returns the active Unix domain socket path.
func (s *Server) SocketPath() string { return s.cfg.SocketPath }

// Start binds the Unix domain socket and starts background workers.
func (s *Server) Start() error {
	if err := os.MkdirAll(filepath.Dir(s.cfg.SocketPath), 0o700); err != nil {
		return fmt.Errorf("create socket dir: %w", err)
	}
	// Remove stale socket if no live server answers on it.
	if _, err := os.Stat(s.cfg.SocketPath); err == nil {
		conn, dialErr := net.DialTimeout("unix", s.cfg.SocketPath, 300*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return fmt.Errorf("agentbus daemon already running on %s", s.cfg.SocketPath)
		}
		_ = os.Remove(s.cfg.SocketPath)
	}

	ln, err := net.Listen("unix", s.cfg.SocketPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.SocketPath, err)
	}
	_ = os.Chmod(s.cfg.SocketPath, 0o600)
	s.listener = ln

	s.wake.Start(s.ctx)
	s.startDiscoveryLoop()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.httpSrv.Serve(ln)
	}()
	return nil
}

// Shutdown stops the server cleanly and removes its socket file.
func (s *Server) Shutdown(ctx context.Context) error {
	s.cancel()
	s.wake.Stop()
	err := s.httpSrv.Shutdown(ctx)
	s.wg.Wait()
	_ = os.Remove(s.cfg.SocketPath)
	return err
}

func (s *Server) startDiscoveryLoop() {
	if s.mux == nil || s.mux.Name() == "none" {
		return
	}
	// Initial discovery pass.
	s.runDiscoveryOnce()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.cfg.DiscoverInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				s.runDiscoveryOnce()
			}
		}
	}()
}

func (s *Server) runDiscoveryOnce() {
	ctx, cancel := context.WithTimeout(s.ctx, 4*time.Second)
	defer cancel()
	if !s.mux.Available(ctx) {
		return
	}
	found, err := s.mux.Discover(ctx)
	if err != nil {
		return
	}
	s.store.MergeDiscovered(s.mux.Name(), found)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"mux":    s.mux.Name(),
		"agents": len(s.store.List()),
	})
}

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("refresh") == "1" {
		s.runDiscoveryOnce()
	}
	writeJSON(w, http.StatusOK, protocol.ListAgentsResponse{
		Agents: s.store.List(),
	})
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req protocol.RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	agent := s.store.Register(req)
	writeJSON(w, http.StatusOK, agent)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	var req protocol.StateUpdateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	agent, err := s.store.UpdateState(req)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, store.ErrAgentNotFound) {
			status = http.StatusNotFound
		}
		writeErr(w, status, err.Error())
		return
	}
	// If an agent transitioned to idle/done and has unread messages, schedule wake-up.
	if (agent.State == protocol.StateIdle || agent.State == protocol.StateDone) && agent.UnreadCount > 0 {
		s.wake.Schedule(s.ctx, agent.ID)
	}
	writeJSON(w, http.StatusOK, agent)
}

func (s *Server) handleDeregister(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	removed := s.store.Deregister(id)
	writeJSON(w, http.StatusOK, map[string]any{"removed": removed})
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	peek := r.URL.Query().Get("peek") == "1"
	agentID, msgs, err := s.store.Drain(id, peek)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	if msgs == nil {
		msgs = []protocol.Message{}
	}
	writeJSON(w, http.StatusOK, protocol.DrainResponse{
		AgentID:  agentID,
		Messages: msgs,
	})
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	var req protocol.SendRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	msg, target, err := s.store.Send(req)
	if err != nil {
		// If target wasn't found yet, run a one-shot mux discovery and retry once.
		if errors.Is(err, store.ErrAgentNotFound) && s.mux != nil && s.mux.Name() != "none" {
			s.runDiscoveryOnce()
			msg, target, err = s.store.Send(req)
		}
	}
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, store.ErrAgentNotFound):
			status = http.StatusNotFound
		case errors.Is(err, store.ErrAmbiguous):
			status = http.StatusConflict
		case errors.Is(err, store.ErrRefused), errors.Is(err, store.ErrZoneDenied):
			status = http.StatusForbidden
		}
		writeErr(w, status, err.Error())
		return
	}

	deliveryStatus := "queued"
	if target.Policy == protocol.PolicyAccept && target.Mux.BlockID != "" && target.Mux.Backend == s.mux.Name() {
		s.wake.Schedule(s.ctx, target.ID)
		deliveryStatus = "wakeup_scheduled"
	}

	writeJSON(w, http.StatusOK, protocol.SendResponse{
		Message: msg,
		Status:  deliveryStatus,
	})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch, unsub := s.store.Subscribe()
	defer unsub()

	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.ctx.Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			if err := enc.Encode(ev); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// ParseZoneRules parses comma-separated or slice rules like "restricted:default" or "zone-a->zone-b".
func ParseZoneRules(raw []string) ([]store.ZoneRule, error) {
	var rules []store.ZoneRule
	for _, entry := range raw {
		for _, part := range strings.Split(entry, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			var from, to string
			if idx := strings.Index(part, "->"); idx != -1 {
				from, to = part[:idx], part[idx+2:]
			} else if idx := strings.Index(part, ":"); idx != -1 {
				from, to = part[:idx], part[idx+1:]
			} else {
				return nil, fmt.Errorf("invalid zone rule %q (expected from:to or from->to)", part)
			}
			from = strings.TrimSpace(from)
			to = strings.TrimSpace(to)
			if from == "" || to == "" {
				return nil, fmt.Errorf("invalid zone rule %q (empty zone)", part)
			}
			rules = append(rules, store.ZoneRule{From: from, To: to})
		}
	}
	return rules, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, protocol.ErrorResponse{Error: msg})
}
