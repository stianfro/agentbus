package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/stianfro/agentbus/internal/daemon"
	"github.com/stianfro/agentbus/internal/protocol"
)

// Client talks to the local agentbus daemon over its Unix domain socket.
type Client struct {
	socketPath string
	http       *http.Client
}

// New creates a Client for socketPath (or daemon.DefaultSocketPath() if empty).
func New(socketPath string) *Client {
	if socketPath == "" {
		socketPath = daemon.DefaultSocketPath()
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		socketPath: socketPath,
		http: &http.Client{
			Transport: tr,
			Timeout:   10 * time.Second,
		},
	}
}

// SocketPath returns the socket path this client dials.
func (c *Client) SocketPath() string { return c.socketPath }

// Ping checks whether the daemon is reachable.
func (c *Client) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://agentbus/v1/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeError(resp)
	}
	return nil
}

// ListAgents returns all active agents on the bus.
func (c *Client) ListAgents(ctx context.Context, refresh bool) ([]protocol.Agent, error) {
	u := "http://agentbus/v1/agents"
	if refresh {
		u += "?refresh=1"
	}
	var out protocol.ListAgentsResponse
	if err := c.doJSON(ctx, http.MethodGet, u, nil, &out); err != nil {
		return nil, err
	}
	return out.Agents, nil
}

// Register creates or updates an agent entry.
func (c *Client) Register(ctx context.Context, req protocol.RegisterRequest) (protocol.Agent, error) {
	var out protocol.Agent
	err := c.doJSON(ctx, http.MethodPost, "http://agentbus/v1/agents/register", req, &out)
	return out, err
}

// UpdateState updates an agent's state, summary, or inbound policy.
func (c *Client) UpdateState(ctx context.Context, req protocol.StateUpdateRequest) (protocol.Agent, error) {
	var out protocol.Agent
	err := c.doJSON(ctx, http.MethodPost, "http://agentbus/v1/agents/state", req, &out)
	return out, err
}

// Deregister removes an agent from the bus.
func (c *Client) Deregister(ctx context.Context, id string) error {
	u := "http://agentbus/v1/agents/" + url.PathEscape(id)
	return c.doJSON(ctx, http.MethodDelete, u, nil, nil)
}

// Send queues a plain-text message for a target agent.
func (c *Client) Send(ctx context.Context, req protocol.SendRequest) (protocol.SendResponse, error) {
	var out protocol.SendResponse
	err := c.doJSON(ctx, http.MethodPost, "http://agentbus/v1/messages", req, &out)
	return out, err
}

// Drain returns unread messages for an agent (marking them delivered unless peek is true).
func (c *Client) Drain(ctx context.Context, agentRef string, peek bool) (protocol.DrainResponse, error) {
	u := "http://agentbus/v1/agents/" + url.PathEscape(agentRef) + "/drain"
	if peek {
		u += "?peek=1"
	}
	var out protocol.DrainResponse
	err := c.doJSON(ctx, http.MethodPost, u, nil, &out)
	return out, err
}

// Watch streams live events from the daemon until ctx is canceled.
func (c *Client) Watch(ctx context.Context, fn func(protocol.Event)) error {
	streamClient := &http.Client{Transport: c.http.Transport}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://agentbus/v1/events", nil)
	if err != nil {
		return err
	}
	resp, err := streamClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeError(resp)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var ev protocol.Event
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			continue
		}
		fn(ev)
	}
	return scanner.Err()
}

func (c *Client) doJSON(ctx context.Context, method, rawURL string, body any, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeError(resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func decodeError(resp *http.Response) error {
	var er protocol.ErrorResponse
	if err := json.NewDecoder(resp.Body).Decode(&er); err == nil && er.Error != "" {
		return fmt.Errorf("%s", er.Error)
	}
	return fmt.Errorf("daemon returned HTTP %d", resp.StatusCode)
}
