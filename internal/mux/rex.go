package mux

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/stianfro/agentbus/internal/protocol"
)

// CmdRunner executes a rex CLI invocation and returns stdout.
type CmdRunner func(ctx context.Context, args ...string) ([]byte, error)

// Rex implements Backend using the Rex terminal multiplexer CLI.
type Rex struct {
	Binary     string
	Run        CmdRunner
	NudgePause time.Duration
}

// NewRex constructs a Rex backend using the named binary (default "rex").
func NewRex(binary string) *Rex {
	if binary == "" {
		binary = "rex"
	}
	r := &Rex{
		Binary:     binary,
		NudgePause: 50 * time.Millisecond,
	}
	r.Run = r.defaultRun
	return r
}

func (r *Rex) Name() string { return "rex" }

func (r *Rex) defaultRun(ctx context.Context, args ...string) ([]byte, error) {
	fullArgs := append([]string{"--autostart=false"}, args...)
	cmd := exec.CommandContext(ctx, r.Binary, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("rex %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return nil, fmt.Errorf("rex %s: %w", strings.Join(args, " "), err)
	}
	return stdout.Bytes(), nil
}

func (r *Rex) exec(ctx context.Context, args ...string) ([]byte, error) {
	if r.Run != nil {
		return r.Run(ctx, args...)
	}
	return r.defaultRun(ctx, args...)
}

// Available checks whether the rex binary exists and its local server answers.
func (r *Rex) Available(ctx context.Context) bool {
	if r.Run == nil {
		if _, err := exec.LookPath(r.Binary); err != nil {
			return false
		}
	}
	_, err := r.exec(ctx, "ls", "--json")
	return err == nil
}

type rexSessionList struct {
	Sessions []struct {
		SessionID string `json:"session_id"`
		Label     string `json:"label"`
	} `json:"sessions"`
}

type rexWindowList struct {
	SessionID string `json:"session_id"`
	Label     string `json:"label"`
	Windows   []struct {
		WindowID string `json:"window_id"`
		Label    string `json:"label"`
		Layers   []struct {
			Blocks []struct {
				BlockID     string `json:"block_id"`
				Label       string `json:"label"`
				CreatorName string `json:"creator_name"`
			} `json:"blocks"`
		} `json:"layers"`
	} `json:"windows"`
}

type rexProgramStatus struct {
	Records []struct {
		State        string `json:"state"`
		App          string `json:"app"`
		EffectiveApp string `json:"effective_app"`
		Msg          string `json:"msg"`
		Owner        struct {
			PID  int    `json:"pid"`
			Name string `json:"name"`
		} `json:"owner"`
	} `json:"records"`
}

type rexProcessInfo struct {
	LastExit   *int `json:"last_exit"`
	Foreground *struct {
		PID   int    `json:"pid"`
		Name  string `json:"name"`
		Path  string `json:"path"`
		Argv0 string `json:"argv0"`
		Cwd   string `json:"cwd"`
	} `json:"foreground"`
}

// Discover inspects Rex terminal blocks metadata (never terminal scrollback)
// and returns recognized coding agent sessions.
func (r *Rex) Discover(ctx context.Context) ([]protocol.Agent, error) {
	raw, err := r.exec(ctx, "ls", "--json")
	if err != nil {
		return nil, err
	}
	var sl rexSessionList
	if err := json.Unmarshal(raw, &sl); err != nil {
		return nil, fmt.Errorf("parse rex ls: %w", err)
	}

	var locs []protocol.MuxLocation
	for _, sess := range sl.Sessions {
		wraw, err := r.exec(ctx, "window", "ls", "-s", sess.SessionID, "--json")
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		var wl rexWindowList
		if err := json.Unmarshal(wraw, &wl); err != nil {
			continue
		}
		for _, win := range wl.Windows {
			for _, layer := range win.Layers {
				for _, blk := range layer.Blocks {
					if blk.CreatorName != "com.superlogical.terminal" {
						continue
					}
					locs = append(locs, protocol.MuxLocation{
						Backend:      "rex",
						SessionID:    sess.SessionID,
						SessionLabel: sess.Label,
						WindowID:     win.WindowID,
						WindowLabel:  win.Label,
						BlockID:      blk.BlockID,
					})
				}
			}
		}
	}

	if len(locs) == 0 {
		return nil, nil
	}

	// Inspect terminal blocks concurrently with bounded parallelism.
	const maxWorkers = 8
	workers := maxWorkers
	if len(locs) < workers {
		workers = len(locs)
	}
	jobs := make(chan protocol.MuxLocation, len(locs))
	for _, loc := range locs {
		jobs <- loc
	}
	close(jobs)

	var (
		mu     sync.Mutex
		agents []protocol.Agent
		wg     sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loc := range jobs {
				if ctx.Err() != nil {
					return
				}
				if agent, ok := r.inspectForDiscovery(ctx, loc); ok {
					mu.Lock()
					agents = append(agents, agent)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return agents, nil
}

func (r *Rex) inspectForDiscovery(ctx context.Context, loc protocol.MuxLocation) (protocol.Agent, bool) {
	ps, psErr := r.callProgramStatus(ctx, loc)
	proc, procErr := r.callProcess(ctx, loc)
	if psErr != nil && procErr != nil {
		return protocol.Agent{}, false
	}

	harness, ok := detectHarness(ps, proc)
	if !ok {
		return protocol.Agent{}, false
	}

	state, summary, pid := extractStatus(ps, proc)
	var cwd string
	if proc != nil && proc.Foreground != nil {
		cwd = proc.Foreground.Cwd
	}

	name := buildRexAgentName(loc, harness, cwd)
	return protocol.Agent{
		ID:         loc.BlockID,
		Name:       name,
		Harness:    harness,
		Cwd:        cwd,
		State:      state,
		Summary:    summary,
		PID:        pid,
		Mux:        loc,
		Discovered: true,
	}, true
}

// Inspect returns the live state of a single Rex block via OSC 7501 program_status.
func (r *Rex) Inspect(ctx context.Context, loc protocol.MuxLocation) (PaneStatus, error) {
	if loc.BlockID == "" {
		return PaneStatus{}, errors.New("rex inspect: missing block_id")
	}
	ps, err := r.callProgramStatus(ctx, loc)
	if err != nil {
		// Distinguish dead/gone block from transient failure using process check.
		if _, pErr := r.callProcess(ctx, loc); pErr != nil {
			return PaneStatus{Alive: false}, nil
		}
		return PaneStatus{Alive: true, State: protocol.StateUnknown}, nil
	}

	proc, _ := r.callProcess(ctx, loc)
	state, summary, pid := extractStatus(ps, proc)
	app := ""
	if len(ps.Records) > 0 {
		app = ps.Records[0].EffectiveApp
		if app == "" {
			app = ps.Records[0].App
		}
	}
	cwd := ""
	if proc != nil && proc.Foreground != nil {
		cwd = proc.Foreground.Cwd
	}

	return PaneStatus{
		Alive:   true,
		State:   state,
		Summary: summary,
		App:     app,
		PID:     pid,
		Cwd:     cwd,
	}, nil
}

// Nudge types a single sanitized ASCII line into a Rex terminal block and presses Enter.
func (r *Rex) Nudge(ctx context.Context, loc protocol.MuxLocation, line string) error {
	if loc.BlockID == "" {
		return errors.New("rex nudge: missing block_id")
	}
	clean := sanitizeSingleLine(line)
	if clean == "" {
		return errors.New("rex nudge: empty doorbell line")
	}

	sendArgs := []string{"send"}
	if loc.SessionID != "" {
		sendArgs = append(sendArgs, "-s", loc.SessionID)
	}
	sendArgs = append(sendArgs, "-b", loc.BlockID, "--", clean)
	if _, err := r.exec(ctx, sendArgs...); err != nil {
		return err
	}

	if r.NudgePause > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.NudgePause):
		}
	}

	keyArgs := []string{"send-key"}
	if loc.SessionID != "" {
		keyArgs = append(keyArgs, "-s", loc.SessionID)
	}
	keyArgs = append(keyArgs, "-b", loc.BlockID, "enter")
	_, err := r.exec(ctx, keyArgs...)
	return err
}

func (r *Rex) callProgramStatus(ctx context.Context, loc protocol.MuxLocation) (*rexProgramStatus, error) {
	args := []string{"block", "call"}
	if loc.SessionID != "" {
		args = append(args, "-s", loc.SessionID)
	}
	args = append(args, "-b", loc.BlockID, "program_status")
	raw, err := r.exec(ctx, args...)
	if err != nil {
		return nil, err
	}
	var out rexProgramStatus
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (r *Rex) callProcess(ctx context.Context, loc protocol.MuxLocation) (*rexProcessInfo, error) {
	args := []string{"block", "call"}
	if loc.SessionID != "" {
		args = append(args, "-s", loc.SessionID)
	}
	args = append(args, "-b", loc.BlockID, "process")
	raw, err := r.exec(ctx, args...)
	if err != nil {
		return nil, err
	}
	var out rexProcessInfo
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func detectHarness(ps *rexProgramStatus, proc *rexProcessInfo) (protocol.Harness, bool) {
	if ps != nil {
		for _, rec := range ps.Records {
			for _, candidate := range []string{rec.EffectiveApp, rec.App, rec.Owner.Name} {
				if h, ok := classifyHarness(candidate); ok {
					return h, true
				}
			}
		}
	}
	if proc != nil && proc.Foreground != nil {
		for _, candidate := range []string{proc.Foreground.Name, filepath.Base(proc.Foreground.Path), filepath.Base(proc.Foreground.Argv0)} {
			if h, ok := classifyHarness(candidate); ok {
				return h, true
			}
		}
	}
	return "", false
}

func classifyHarness(name string) (protocol.Harness, bool) {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" {
		return "", false
	}
	switch {
	case n == "agy" || strings.Contains(n, "antigravity"):
		return protocol.HarnessAgy, true
	case n == "claude" || strings.HasPrefix(n, "claude-") || strings.Contains(n, "claude"):
		return protocol.HarnessClaude, true
	case n == "codex" || strings.HasPrefix(n, "codex-"):
		return protocol.HarnessCodex, true
	case n == "opencode" || strings.HasPrefix(n, "opencode-"):
		return protocol.HarnessOpenCode, true
	default:
		return "", false
	}
}

func extractStatus(ps *rexProgramStatus, proc *rexProcessInfo) (protocol.State, string, int) {
	state := protocol.StateIdle
	summary := ""
	pid := 0

	if proc != nil && proc.Foreground != nil {
		pid = proc.Foreground.PID
	}

	if ps == nil || len(ps.Records) == 0 {
		return state, summary, pid
	}

	summary = ps.Records[0].Msg
	if ps.Records[0].Owner.PID > 0 {
		pid = ps.Records[0].Owner.PID
	}

	// Priority: blocked > working > primary record state.
	hasWorking := false
	for _, rec := range ps.Records {
		st := normalizeState(rec.State)
		if st == protocol.StateBlocked {
			return protocol.StateBlocked, summary, pid
		}
		if st == protocol.StateWorking {
			hasWorking = true
		}
	}
	if hasWorking {
		return protocol.StateWorking, summary, pid
	}
	return normalizeState(ps.Records[0].State), summary, pid
}

func normalizeState(s string) protocol.State {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "idle":
		return protocol.StateIdle
	case "working":
		return protocol.StateWorking
	case "blocked":
		return protocol.StateBlocked
	case "done":
		return protocol.StateDone
	case "error":
		return protocol.StateError
	default:
		return protocol.StateUnknown
	}
}

func buildRexAgentName(loc protocol.MuxLocation, harness protocol.Harness, cwd string) string {
	sess := strings.TrimSpace(loc.SessionLabel)
	win := strings.TrimSpace(loc.WindowLabel)
	if sess != "" && win != "" && !strings.HasPrefix(win, "Window ") {
		return sess + "/" + win
	}
	suffix := shortBlockSuffix(loc.BlockID)
	if sess != "" {
		if suffix != "" {
			return sess + "/" + string(harness) + "-" + suffix
		}
		return sess + "/" + string(harness)
	}
	if cwd != "" {
		if suffix != "" {
			return string(harness) + ":" + filepath.Base(cwd) + "-" + suffix
		}
		return string(harness) + ":" + filepath.Base(cwd)
	}
	return string(harness) + "-" + loc.BlockID
}

func shortBlockSuffix(blockID string) string {
	if len(blockID) >= 4 {
		return blockID[len(blockID)-4:]
	}
	return blockID
}

func sanitizeSingleLine(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == '\n' || r == '\r' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if r >= 32 && r <= 126 {
			b.WriteRune(r)
		}
	}
	out := strings.TrimSpace(b.String())
	if len(out) > 200 {
		out = out[:197] + "..."
	}
	return out
}
