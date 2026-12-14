package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/stianfro/agentbus/internal/client"
	"github.com/stianfro/agentbus/internal/protocol"
)

const serverVersion = "0.1.0"

// Identity holds the caller's agent identity (derived from env / flags).
type Identity struct {
	AgentID string
	Name    string
	Harness protocol.Harness
	Zone    string
}

// Server implements a minimal spec-compliant MCP stdio server (JSON-RPC 2.0).
type Server struct {
	client *client.Client
	id     Identity
}

// NewServer creates an MCP stdio server backed by the given agentbus client.
func NewServer(c *client.Client, id Identity) *Server {
	return &Server{client: c, id: id}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// Serve runs the JSON-RPC 2.0 stdio loop until r reaches EOF or ctx is canceled.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(w)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			_ = enc.Encode(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			continue
		}
		// Notifications have no ID and receive no response.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}
		resp := s.handle(ctx, req)
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (s *Server) handle(ctx context.Context, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &params)
		ver := params.ProtocolVersion
		if ver == "" {
			ver = "2025-03-26"
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": ver,
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    "agentbus",
					"version": serverVersion,
				},
				"instructions": "Local cross-harness agent messaging bus. Use list_agents to discover peers, send_message to message them, and read_messages to read your inbox.",
			},
		}

	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}

	case "tools/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": toolDefinitions(),
			},
		}

	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid params: " + err.Error()},
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  s.callTool(ctx, params.Name, params.Arguments),
		}

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) toolResult {
	switch name {
	case "list_agents":
		agents, err := s.client.ListAgents(ctx, true)
		if err != nil {
			return errToolResult(err)
		}
		if len(agents) == 0 {
			return textToolResult("No active agents found on agentbus.")
		}
		b, _ := json.MarshalIndent(agents, "", "  ")
		return textToolResult(string(b))

	case "send_message":
		var args struct {
			To      string `json:"to"`
			Message string `json:"message"`
			Body    string `json:"body"`
			ReplyTo string `json:"reply_to"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return errToolResult(fmt.Errorf("invalid arguments: %w", err))
		}
		body := strings.TrimSpace(args.Message)
		if body == "" {
			body = strings.TrimSpace(args.Body)
		}
		if strings.TrimSpace(args.To) == "" || body == "" {
			return errToolResult(fmt.Errorf("both 'to' and 'message' are required"))
		}
		resp, err := s.client.Send(ctx, protocol.SendRequest{
			FromID:      s.id.AgentID,
			FromName:    s.id.Name,
			FromHarness: s.id.Harness,
			FromZone:    s.id.Zone,
			To:          args.To,
			Body:        body,
			ReplyTo:     args.ReplyTo,
		})
		if err != nil {
			return errToolResult(err)
		}
		b, _ := json.MarshalIndent(resp, "", "  ")
		return textToolResult(string(b))

	case "read_messages":
		var args struct {
			Agent string `json:"agent"`
			Peek  bool   `json:"peek"`
		}
		_ = json.Unmarshal(rawArgs, &args)
		ref := strings.TrimSpace(args.Agent)
		if ref == "" {
			ref = s.id.AgentID
		}
		if ref == "" {
			return errToolResult(fmt.Errorf("cannot determine current agent ID (pass 'agent' or run inside Rex / set AGENTBUS_ID)"))
		}
		resp, err := s.client.Drain(ctx, ref, args.Peek)
		if err != nil {
			return errToolResult(err)
		}
		if len(resp.Messages) == 0 {
			return textToolResult("No unread messages.")
		}
		b, _ := json.MarshalIndent(resp, "", "  ")
		return textToolResult(string(b))

	default:
		return errToolResult(fmt.Errorf("unknown tool %q", name))
	}
}

func textToolResult(text string) toolResult {
	return toolResult{
		Content: []toolContent{{Type: "text", Text: text}},
	}
}

func errToolResult(err error) toolResult {
	return toolResult{
		Content: []toolContent{{Type: "text", Text: err.Error()}},
		IsError: true,
	}
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "list_agents",
			"description": "List active AI coding agent sessions reachable on the local machine across agy, Claude Code, Codex, and OpenCode.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "send_message",
			"description": "Send a plain-text message to another active agent session by name, ID, or unique suffix. Queues mid-turn if busy, or wakes it cleanly when idle.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to": map[string]any{
						"type":        "string",
						"description": "Target agent name, ID, or unique suffix (from list_agents).",
					},
					"message": map[string]any{
						"type":        "string",
						"description": "Plain-text message body to send.",
					},
					"reply_to": map[string]any{
						"type":        "string",
						"description": "Optional message ID being replied to.",
					},
				},
				"required": []string{"to", "message"},
			},
		},
		{
			"name":        "read_messages",
			"description": "Read and mark as delivered any unread messages in this agent's inbox.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"peek": map[string]any{
						"type":        "boolean",
						"description": "If true, leave messages unread.",
					},
					"agent": map[string]any{
						"type":        "string",
						"description": "Optional agent ID override (defaults to current session).",
					},
				},
			},
		},
	}
}
