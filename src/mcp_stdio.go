// mcp_stdio.go
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// JSON-RPC request/response structs
type rpcReq struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResp struct {
	JSONRPC string  `json:"jsonrpc"`
	ID      any     `json:"id,omitempty"`
	Result  any     `json:"result,omitempty"`
	Error   *rpcErr `json:"error,omitempty"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// MCP stdio server
type MCPStdioServer struct {
	ServerName string
	Version    string
	Tools      map[string]Tool
	Client     ReportAPI
	out        *json.Encoder
}

func NewMCPStdioServer(serverName, version string, tools map[string]Tool, client ReportAPI) *MCPStdioServer {
	return &MCPStdioServer{
		ServerName: serverName,
		Version:    version,
		Tools:      tools,
		Client:     client,
		out:        json.NewEncoder(os.Stdout),
	}
}

func (s *MCPStdioServer) Run() error {
	sc := bufio.NewScanner(os.Stdin)
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, 2*1024*1024)

	debugf("stdin loop started")

	for sc.Scan() {
		line := sc.Bytes()
		debugf("rpc <- %s", string(line)) // stderr

		var req rpcReq
		if err := json.Unmarshal(line, &req); err != nil {
			debugf("bad json: %v", err)
			continue
		}

		resp := s.handle(req)

		if req.ID == nil {
			continue
		}

		// IMPORTANT: write one JSON object per line to stdout
		if err := s.out.Encode(resp); err != nil {
			debugf("stdout encode error: %v", err)
			return err
		}
		os.Stdout.Sync()
		debugf("rpc -> method=%s id=%v", req.Method, req.ID)
	}

	if err := sc.Err(); err != nil {
		debugf("scanner error: %v", err)
		return err
	}
	debugf("stdin closed by client")
	return nil
}

func (s *MCPStdioServer) handle(req rpcReq) rpcResp {
	resp := rpcResp{JSONRPC: "2.0", ID: req.ID}

	switch req.Method {

	case "initialize":
		// Respond immediately with server info + tool capability
		resp.Result = map[string]any{
			"protocolVersion": "2025-06-18",
			"serverInfo": map[string]any{
				"name":    s.ServerName,
				"version": s.Version,
			},
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
		}
		return resp

	case "tools/list":
		tools := make([]map[string]any, 0, len(s.Tools))
		for _, t := range s.Tools {
			entry := map[string]any{
				"name":        t.Name,
				"description": t.Description,
			}
			if t.InputSchema != nil {
				entry["inputSchema"] = t.InputSchema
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
			resp.Error = &rpcErr{Code: -32602, Message: "Invalid params", Data: err.Error()}
			return resp
		}

		tool, ok := s.Tools[p.Name]
		if !ok {
			resp.Error = &rpcErr{Code: -32601, Message: "Unknown tool", Data: p.Name}
			return resp
		}

		// Tool execution timeout guard (prevents Claude hanging forever)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		out, err := tool.Invoke(ctx, p.Arguments, s.Client)
		if err != nil {
			resp.Result = map[string]any{
				"isError": true,
				"content": []map[string]any{
					{"type": "text", "text": err.Error()},
				},
			}
			return resp
		}

		// Return tool result as JSON text (Claude-friendly)
		b, _ := json.Marshal(out)
		resp.Result = map[string]any{
			"isError": false,
			"content": []map[string]any{
				{"type": "text", "text": string(b)},
			},
		}
		return resp

	default:
		resp.Error = &rpcErr{Code: -32601, Message: "Method not found", Data: req.Method}
		return resp
	}
}

// Helpful for debugging locally
func debugf(format string, args ...any) {
	// Write logs to stderr so stdout remains pure JSON-RPC
	_, _ = fmt.Fprintf(os.Stderr, format+"\n", args...)
}
