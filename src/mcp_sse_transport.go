package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

/*
Claude "SSE transport" pattern:

- GET  /sse                      -> opens SSE stream, returns events
- POST /messages?session_id=...   -> client sends JSON-RPC requests
                                   server responds by pushing JSON-RPC responses over SSE

This file wires MCP tool calls to your existing registry (map[string]Tool).
*/

type jsonrpcReq struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonrpcResp struct {
	JSONRPC string      `json:"jsonrpc"`
	ID      any         `json:"id,omitempty"`
	Result  any         `json:"result,omitempty"`
	Error   *jsonrpcErr `json:"error,omitempty"`
}

type jsonrpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type sseSession struct {
	id      string
	events  chan []byte
	closed  chan struct{}
	created time.Time
}

type sseSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*sseSession
}

func newSessionStore() *sseSessionStore {
	return &sseSessionStore{sessions: make(map[string]*sseSession)}
}

func (s *sseSessionStore) create() *sseSession {
	id := newSessionID()
	ss := &sseSession{
		id:      id,
		events:  make(chan []byte, 64),
		closed:  make(chan struct{}),
		created: time.Now(),
	}
	s.mu.Lock()
	s.sessions[id] = ss
	s.mu.Unlock()
	return ss
}

func (s *sseSessionStore) get(id string) (*sseSession, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ss, ok := s.sessions[id]
	return ss, ok
}

func (s *sseSessionStore) delete(id string) {
	s.mu.Lock()
	ss, ok := s.sessions[id]
	if ok {
		delete(s.sessions, id)
	}
	s.mu.Unlock()
	if ok {
		close(ss.closed)
		close(ss.events)
	}
}

func newSessionID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type MCPSSETransport struct {
	ServerName string
	Version    string
	Tools      map[string]Tool
	Store      *sseSessionStore
}

func NewMCPSSETransport(serverName, version string, tools map[string]Tool) *MCPSSETransport {
	return &MCPSSETransport{
		ServerName: serverName,
		Version:    version,
		Tools:      tools,
		Store:      newSessionStore(),
	}
}

// GET /sse
func (t *MCPSSETransport) HandleSSE(w http.ResponseWriter, r *http.Request) {
	accept := r.Header.Get("Accept")
	if accept != "" && !strings.Contains(accept, "text/event-stream") {
		http.Error(w, "client must accept text/event-stream", http.StatusNotAcceptable)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ss := t.Store.create()
	defer t.Store.delete(ss.id)

	// SSE headers
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")

	// Tell client where to POST JSON-RPC messages for this session.
	// We send an "endpoint" event with a relative messages URL.
	// Claude will POST to it with the session_id.
	endpoint := map[string]any{
		"session_id": ss.id,
		"messages":   fmt.Sprintf("/messages?session_id=%s", ss.id),
	}
	writeSSEEvent(w, "endpoint", mustJSON(endpoint))
	flusher.Flush()

	// Keepalive pings (comment lines are fine for SSE)
	keepalive := time.NewTicker(20 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ss.closed:
			return
		case <-keepalive.C:
			io.WriteString(w, ": keepalive\n\n")
			flusher.Flush()
		case msg, ok := <-ss.events:
			if !ok {
				return
			}
			// We send responses as "message" events
			writeSSEEvent(w, "message", msg)
			flusher.Flush()
		}
	}
}

// POST /messages?session_id=...
func (t *MCPSSETransport) HandleMessages(reportClient ReportAPI) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		sessionID := r.URL.Query().Get("session_id")
		if sessionID == "" {
			http.Error(w, "missing session_id", http.StatusBadRequest)
			return
		}
		ss, ok := t.Store.get(sessionID)
		if !ok {
			http.Error(w, "unknown session_id", http.StatusNotFound)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil {
			http.Error(w, "read body failed", http.StatusBadRequest)
			return
		}

		reqs, isBatch, err := parseJSONRPCRequests(body)
		if err != nil {
			http.Error(w, "invalid JSON-RPC", http.StatusBadRequest)
			return
		}

		// Process each request and push responses onto the SSE stream
		ctx := r.Context()
		for _, req := range reqs {
			resp := t.handleRPC(ctx, req, reportClient)

			// For JSON-RPC notifications (no id), do not respond
			if req.ID == nil {
				continue
			}
			ss.events <- mustJSON(resp)
		}

		// POST returns quickly; responses go over SSE
		w.Header().Set("Content-Type", "application/json")
		if isBatch {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"ok":true,"accepted":true,"batch":true}`))
		} else {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"ok":true,"accepted":true}`))
		}
	}
}

/* ---------------- JSON-RPC methods ---------------- */

func (t *MCPSSETransport) handleRPC(ctx context.Context, req jsonrpcReq, reportClient ReportAPI) jsonrpcResp {
	resp := jsonrpcResp{JSONRPC: "2.0", ID: req.ID}

	switch req.Method {

	case "initialize":
		resp.Result = map[string]any{
			"serverInfo": map[string]any{
				"name":    t.ServerName,
				"version": t.Version,
			},
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
		}
		return resp

	case "tools/list":
		tools := make([]map[string]any, 0, len(t.Tools))
		for _, tool := range t.Tools {
			entry := map[string]any{
				"name":        tool.Name,
				"description": tool.Description,
			}
			if tool.InputSchema != nil {
				entry["inputSchema"] = tool.InputSchema
			}
			tools = append(tools, entry)
		}
		resp.Result = map[string]any{"tools": tools}
		return resp

	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			resp.Error = &jsonrpcErr{Code: -32602, Message: "Invalid params", Data: err.Error()}
			return resp
		}
		tool, ok := t.Tools[p.Name]
		if !ok {
			resp.Error = &jsonrpcErr{Code: -32601, Message: "Unknown tool", Data: p.Name}
			return resp
		}

		out, err := tool.Invoke(ctx, p.Arguments, reportClient)
		if err != nil {
			// Tool error returned as content (Claude-friendly)
			resp.Result = map[string]any{
				"isError": true,
				"content": []map[string]any{
					{"type": "text", "text": err.Error()},
				},
			}
			return resp
		}

		// Return JSON payload as text so the assistant can parse/display it
		b, _ := json.Marshal(out)
		resp.Result = map[string]any{
			"isError": false,
			"content": []map[string]any{
				{"type": "text", "text": string(b)},
			},
		}
		return resp

	default:
		resp.Error = &jsonrpcErr{Code: -32601, Message: "Method not found", Data: req.Method}
		return resp
	}
}

/* ---------------- helpers ---------------- */

func parseJSONRPCRequests(body []byte) ([]jsonrpcReq, bool, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, false, fmt.Errorf("empty body")
	}
	if body[0] == '[' {
		var reqs []jsonrpcReq
		if err := json.Unmarshal(body, &reqs); err != nil {
			return nil, false, err
		}
		return reqs, true, nil
	}
	var req jsonrpcReq
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, false, err
	}
	return []jsonrpcReq{req}, false, nil
}

func writeSSEEvent(w io.Writer, event string, data []byte) {
	// SSE format:
	// event: <name>
	// data: <json>
	// <blank line>
	if event != "" {
		_, _ = io.WriteString(w, "event: "+event+"\n")
	}
	_, _ = io.WriteString(w, "data: ")
	_, _ = w.Write(data)
	_, _ = io.WriteString(w, "\n\n")
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
