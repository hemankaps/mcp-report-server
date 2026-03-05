package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Tool struct {
	Name        string
	Description string
	InputSchema map[string]any
	Invoke      func(ctx context.Context, args json.RawMessage, client ReportAPI) (any, error)
}

// Build the registry once; /mcp/call will route by name.
func buildRegistry() map[string]Tool {
	return map[string]Tool{
		// Add your tools here. Example:
		"generate_appraisal_report": {
			Name:        "generate_appraisal_report",
			Description: "POST /api/reports/generate/appraisal/{appraisal_id}",
			InputSchema: schemaGenerateAppraisal(),
			Invoke:      invokeGenerateAppraisal,
		},
		"get_report_status": {
			Name:        "get_report_status",
			Description: "Get /api/reports/status/{reportId}",
			InputSchema: schemaGetReportStatus(),
			Invoke:      invokeGetReportStatus,
		},
		// ... add other tools as needed
	}
}

func schemaGetReportStatus() map[string]any {
	return map[string]any{
		"$schema":  "https://json-schema.org/draft/2020-12/schema",
		"type":     "object",
		"required": []string{"reportId"},
		"properties": map[string]any{
			"reportId": map[string]any{
				"type":        "string",
				"description": "Path parameter for the report status endpoint (e.g., '12345').",
			},
		},
		"additionalProperties": false,
	}
}

func schemaGenerateAppraisal() map[string]any {
	return map[string]any{
		"$schema":  "https://json-schema.org/draft/2020-12/schema",
		"type":     "object",
		"required": []string{"appraisal_id", "payload"},
		"properties": map[string]any{
			"appraisal_id": map[string]any{
				"type":        "string",
				"description": "Path parameter for the appraisal endpoint (e.g., '433').",
			},
			"payload": map[string]any{
				"type":                 "object",
				"description":          "Request body forwarded as-is to the appraisal API.",
				"additionalProperties": true,
			},
			"idempotency_key": map[string]any{
				"type":        "string",
				"description": "Optional Idempotency-Key header.",
			},
		},
		"additionalProperties": false,
	}
}

func main() {
	//port := getenv("PORT", "3000")

	registry := buildRegistry()

	// Use your real client or your minimal client that hits localhost:8080
	reportClient := NewAppraisalHTTPClient("http://localhost:3000") // example below, or reuse yours

	transport := os.Getenv("MCP_TRANSPORT")
	if transport == "stdio" || transport == "" {
		// Claude local MCP expects stdio
		s := NewMCPStdioServer("mcp-report-server-go", "1.0.0", registry, reportClient)
		log.Println("Starting MCP stdio server… (logs on stderr)")
		if err := s.Run(); err != nil {
			log.Fatal(err)
		}
		return
	}

	// Swap this with your real client (see RealReportAPIClient below).
	//var reportClient ReportAPI = NewMockReportAPI()

	mcp := NewMCPSSETransport("mcp-report-server-go", "1.0.0", registry)

	mux := http.NewServeMux()

	// ✅ Claude SSE transport endpoints:
	mux.HandleFunc("/sse", mcp.HandleSSE)
	mux.HandleFunc("/messages", mcp.HandleMessages(reportClient))

	mux.HandleFunc("/.well-known/mcp-capabilities", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, capabilitiesResponse())
	})
	mux.HandleFunc("/mcp/call", func(w http.ResponseWriter, r *http.Request) {
		handleCall(w, r, reportClient)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// srv := &http.Server{
	// 	Addr:              ":" + port,
	// 	Handler:           logRequests(mux),
	// 	ReadHeaderTimeout: 5 * time.Second,
	// }
	// log.Printf("MCP SSE server running on http://localhost:3000 (SSE at /sse)")
	// log.Fatal(srv.ListenAndServe())
	// srv := &http.Server{
	// 	Addr:              ":" + port,
	// 	Handler:           logRequests(mux),
	// 	ReadHeaderTimeout: 5 * time.Second,
	// }

	// log.Printf("MCP server listening on http://localhost:%s", port)
	// log.Fatal(srv.ListenAndServe())
}

// AppraisalHTTPClient calls your locally hosted API (localhost:8080).
type AppraisalHTTPClient struct {
	baseURL string
	httpc   *http.Client
}

func NewAppraisalHTTPClient(baseURL string) *AppraisalHTTPClient {
	return &AppraisalHTTPClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpc: &http.Client{
			Timeout: 20 * time.Second,
		},
	}
}

// helper to normalize context
func (c *AppraisalHTTPClient) ctxFrom(ctx any) context.Context {
	if cc, ok := ctx.(context.Context); ok {
		return cc
	}
	return context.Background()
}

func (c *AppraisalHTTPClient) setAuthHeaders(req *http.Request) {
	if v := os.Getenv("AUTH_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("AUTH_HEADER_VALUE"))
	}
	if v := os.Getenv("TENANT_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("TENANT_HEADER_VALUE"))
	}
	req.Header.Set("X-Client", "mcp-report-server-go/appraisal-http-client")
}

// ListTemplates implements ReportAPI
func (c *AppraisalHTTPClient) ListTemplates(ctx any, category *string) ([]ReportTemplate, error) {
	u := c.baseURL + "/api/reports/templates"
	if category != nil && *category != "" {
		vals := url.Values{}
		vals.Set("category", *category)
		u = u + "?" + vals.Encode()
	}
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return nil, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var out []ReportTemplate
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// GenerateReport implements ReportAPI
func (c *AppraisalHTTPClient) GenerateReport(ctx any, opts GenerateOpts) (Job, error) {
	u := c.baseURL + "/api/reports/generate"
	body := map[string]any{
		"template_id":     opts.TemplateID,
		"params":          opts.Params,
		"output_format":   opts.Format,
		"priority":        opts.Priority,
		"dry_run":         opts.DryRun,
		"idempotency_key": opts.IdemKey,
	}
	b, err := json.Marshal(body)
	if err != nil {
		return Job{}, err
	}
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodPost, u, bytes.NewReader(b))
	if err != nil {
		return Job{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return Job{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return Job{}, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var out Job
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Job{}, err
	}
	return out, nil
}

// ConfirmJob implements ReportAPI
func (c *AppraisalHTTPClient) ConfirmJob(ctx any, jobID string) (Job, error) {
	u := c.baseURL + "/api/reports/confirm/" + jobID
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodPost, u, nil)
	if err != nil {
		return Job{}, err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return Job{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return Job{}, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var out Job
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Job{}, err
	}
	return out, nil
}

// GetReportStatus implements ReportAPI
func (c *AppraisalHTTPClient) GetReportStatus(ctx any, reportId string) (Job, error) {
	u := c.baseURL + "/api/reports/status/" + reportId
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodGet, u, nil)
	if err != nil {
		return Job{}, err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return Job{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return Job{}, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var s ReportStatusResp
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return Job{}, err
	}
	j := Job{Status: s.Status, ReportID: &s.ReportID}
	return j, nil
}

// FetchReport implements ReportAPI
func (c *AppraisalHTTPClient) FetchReport(ctx any, jobID string, reportID string, inline bool) (ReportFile, error) {
	u := c.baseURL + "/api/reports/fetch"
	vals := url.Values{}
	if jobID != "" {
		vals.Set("job_id", jobID)
	}
	if reportID != "" {
		vals.Set("report_id", reportID)
	}
	if inline {
		vals.Set("inline", "true")
	}
	if enc := vals.Encode(); enc != "" {
		u = u + "?" + enc
	}
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodGet, u, nil)
	if err != nil {
		return ReportFile{}, err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return ReportFile{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return ReportFile{}, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var out ReportFile
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return ReportFile{}, err
	}
	return out, nil
}

// CancelJob implements ReportAPI
func (c *AppraisalHTTPClient) CancelJob(ctx any, jobID string) error {
	u := c.baseURL + "/api/reports/cancel/" + jobID
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodPost, u, nil)
	if err != nil {
		return err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	return nil
}

// ListReports implements ReportAPI
func (c *AppraisalHTTPClient) ListReports(ctx any, since *string, limit int) ([]ReportListItem, error) {
	u := c.baseURL + "/api/reports"
	vals := url.Values{}
	if since != nil && *since != "" {
		vals.Set("since", *since)
	}
	if limit > 0 {
		vals.Set("limit", strconv.Itoa(limit))
	}
	if enc := vals.Encode(); enc != "" {
		u = u + "?" + enc
	}
	req, err := http.NewRequestWithContext(c.ctxFrom(ctx), http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	c.setAuthHeaders(req)
	resp, err := c.httpc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return nil, fmt.Errorf("downstream %d: %v", resp.StatusCode, e)
	}
	var out []ReportListItem
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

/* ------------------------- MCP Surface ------------------------- */

type CallRequest struct {
	Tool string          `json:"tool"`
	Args json.RawMessage `json:"args"`
}

type CallResponseOK struct {
	OK     bool        `json:"ok"`
	Tool   string      `json:"tool"`
	Result interface{} `json:"result"`
}

type CallResponseErr struct {
	OK     bool        `json:"ok"`
	Tool   string      `json:"tool"`
	Error  string      `json:"error"`
	Detail interface{} `json:"details,omitempty"`
}

func capabilitiesResponse() map[string]any {
	return map[string]any{
		"mcpVersion": "2025-10-01", // illustrative
		"serverName": "mcp-report-server-go",
		"tools": []map[string]any{
			{"name": "list_report_templates", "description": "List available report templates."},
			{"name": "generate_report", "description": "Start a report job to generate appraisal report for a given template and params."},
			{"name": "confirm_job", "description": "Confirm a pending job to run."},
			{"name": "get_report_status", "description": "Get status for a report and the URI if the report is ready."},
			{"name": "fetch_report", "description": "Fetch a finished report (signed URL or inline)."},
			{"name": "cancel_job", "description": "Cancel a queued/running job."},
			{"name": "list_reports", "description": "List recent reports."},
			//{"name": "generate_appraisal_report", "description": "POST appraisal endpoint", "inputSchema": schemaGenerateAppraisal()},
		},
	}
}

func handleCall(w http.ResponseWriter, r *http.Request, client ReportAPI) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req CallRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, req.Tool, http.StatusBadRequest, "invalid JSON", err.Error())
		return
	}

	switch req.Tool {
	case "list_report_templates":
		var args struct {
			Category *string `json:"category,omitempty"`
		}
		if err := json.Unmarshal(req.Args, &args); err != nil && len(req.Args) > 0 {
			writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
			return
		}
		tpls, err := client.ListTemplates(r.Context(), args.Category)
		if err != nil {
			writeErr(w, req.Tool, http.StatusInternalServerError, "failed to list templates", err.Error())
			return
		}
		writeOK(w, req.Tool, map[string]any{"templates": tpls})

	// case "generate_report":
	// 	var args struct {
	// 		TemplateID     string         `json:"template_id"`
	// 		Params         map[string]any `json:"params"`
	// 		OutputFormat   *string        `json:"output_format,omitempty"` // pdf|xlsx|csv
	// 		Priority       *string        `json:"priority,omitempty"`      // low|normal|high
	// 		DryRun         *bool          `json:"dry_run,omitempty"`
	// 		IdempotencyKey *string        `json:"idempotency_key,omitempty"`
	// 	}
	// 	if err := json.Unmarshal(req.Args, &args); err != nil {
	// 		writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
	// 		return
	// 	}
	// 	if args.TemplateID == "" {
	// 		writeErr(w, req.Tool, http.StatusBadRequest, "missing template_id", nil)
	// 		return
	// 	}
	// 	job, err := client.GenerateReport(r.Context(), GenerateOpts{
	// 		TemplateID: args.TemplateID,
	// 		Params:     args.Params,
	// 		Format:     strPtrOr(args.OutputFormat, "pdf"),
	// 		Priority:   strPtrOr(args.Priority, "normal"),
	// 		DryRun:     boolPtrOr(args.DryRun, false),
	// 		IdemKey:    strPtrOr(args.IdempotencyKey, ""),
	// 	})
	// 	if err != nil {
	// 		code := http.StatusInternalServerError
	// 		if errors.Is(err, ErrNeedsConfirmation) {
	// 			// surface as OK response with special status
	// 		} else if errors.Is(err, ErrInvalidParams) {
	// 			code = http.StatusBadRequest
	// 			writeErr(w, req.Tool, code, "invalid params", err.Error())
	// 			return
	// 		}
	// 	}
	// 	writeOK(w, req.Tool, job)

	case "confirm_job":
		var args struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal(req.Args, &args); err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
			return
		}
		if args.JobID == "" {
			writeErr(w, req.Tool, http.StatusBadRequest, "missing job_id", nil)
			return
		}
		job, err := client.ConfirmJob(r.Context(), args.JobID)
		if err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "cannot confirm job", err.Error())
			return
		}
		writeOK(w, req.Tool, job)

	case "get_report_status":
		// Route this tool via the invoke helper which performs the external HTTP call.
		result, err := invokeGetReportStatus(r.Context(), req.Args, client)
		if err != nil {
			writeErr(w, req.Tool, http.StatusInternalServerError, "failed to get status", err.Error())
			return
		}
		writeOK(w, req.Tool, result)

	case "fetch_report":
		var args struct {
			JobID    *string `json:"job_id,omitempty"`
			ReportID *string `json:"report_id,omitempty"`
			Inline   *bool   `json:"inline,omitempty"`
		}
		if err := json.Unmarshal(req.Args, &args); err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
			return
		}
		if (args.JobID == nil || *args.JobID == "") && (args.ReportID == nil || *args.ReportID == "") {
			writeErr(w, req.Tool, http.StatusBadRequest, "provide job_id or report_id", nil)
			return
		}
		rep, err := client.FetchReport(r.Context(), ptrVal(args.JobID), ptrVal(args.ReportID), boolPtrOr(args.Inline, false))
		if err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "failed to fetch report", err.Error())
			return
		}
		writeOK(w, req.Tool, rep)

	case "cancel_job":
		var args struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal(req.Args, &args); err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
			return
		}
		if args.JobID == "" {
			writeErr(w, req.Tool, http.StatusBadRequest, "missing job_id", nil)
			return
		}
		if err := client.CancelJob(r.Context(), args.JobID); err != nil {
			writeErr(w, req.Tool, http.StatusBadRequest, "failed to cancel job", err.Error())
			return
		}
		writeOK(w, req.Tool, map[string]string{"job_id": args.JobID, "status": "CANCELLED"})

	case "list_reports":
		var args struct {
			Since *string `json:"since,omitempty"` // ISO8601
			Limit *int    `json:"limit,omitempty"`
		}
		if err := json.Unmarshal(req.Args, &args); err != nil && len(req.Args) > 0 {
			writeErr(w, req.Tool, http.StatusBadRequest, "invalid args", err.Error())
			return
		}
		items, err := client.ListReports(r.Context(), args.Since, intPtrOr(args.Limit, 50))
		if err != nil {
			writeErr(w, req.Tool, http.StatusInternalServerError, "failed to list reports", err.Error())
			return
		}
		writeOK(w, req.Tool, map[string]any{"items": items})
	case "generate_report":
		result, err := invokeGenerateAppraisal(r.Context(), req.Args, client)
		if err != nil {
			writeErr(w, req.Tool, http.StatusInternalServerError, "failed to generate appraisal report", err.Error())
			return
		}
		writeOK(w, req.Tool, result)
	default:
		writeErr(w, req.Tool, http.StatusNotFound, "unknown tool", req.Tool)
	}
}

/* --------------------- Calling Real API  -------------------- */

// appraisal_tool.go (updated)

func invokeGenerateAppraisal(ctx context.Context, raw json.RawMessage, _ ReportAPI) (any, error) {
	var args struct {
		AppraisalID    string         `json:"appraisal_id"`
		Payload        map[string]any `json:"payload"`
		IdempotencyKey *string        `json:"idempotency_key,omitempty"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, fmt.Errorf("invalid args: %w", err)
	}
	if strings.TrimSpace(args.AppraisalID) == "" {
		return nil, fmt.Errorf("missing appraisal_id")
	}
	if args.Payload == nil {
		args.Payload = map[string]any{}
	}

	baseURL := getenv("BASE_URL", "http://localhost:8080")
	url := strings.TrimRight(baseURL, "/") + "/api/reports/generate/appraisal/" + args.AppraisalID

	bodyBytes, err := json.Marshal(args.Payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(bodyBytes)))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if v := os.Getenv("AUTH_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("AUTH_HEADER_VALUE"))
	}
	if v := os.Getenv("TENANT_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("TENANT_HEADER_VALUE"))
	}
	if args.IdempotencyKey != nil && *args.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", *args.IdempotencyKey)
	}
	req.Header.Set("X-Client", "mcp-report-server-go/real-appraisal-tool")

	httpClient := &http.Client{Timeout: 15 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("post appraisal: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var ebody any
		_ = json.NewDecoder(resp.Body).Decode(&ebody)
		return nil, fmt.Errorf("downstream %d: %v", resp.StatusCode, ebody)
	}

	var out AppraisalGenerateResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if strings.TrimSpace(out.ReportID) == "" {
		return nil, fmt.Errorf("downstream ok but missing reportId")
	}

	// Log the returned report ID for visibility in server logs.
	log.Printf("appraisal generate returned reportId=%s", out.ReportID)

	// Return the same shape back to the LLM client
	return out, nil
}

func invokeGetReportStatus(ctx context.Context, raw json.RawMessage, _ ReportAPI) (any, error) {
	var args struct {
		ReportID       string         `json:"reportId"`
		Payload        map[string]any `json:"payload"`
		IdempotencyKey *string        `json:"idempotency_key,omitempty"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, fmt.Errorf("invalid args: %w", err)
	}
	if strings.TrimSpace(args.ReportID) == "" {
		return nil, fmt.Errorf("missing report_id")
	}
	if args.Payload == nil {
		args.Payload = map[string]any{}
	}

	baseURL := getenv("BASE_URL", "http://localhost:8080")
	url := strings.TrimRight(baseURL, "/") + "/api/reports/status/" + args.ReportID

	log.Printf("invokeGetReportStatus: calling URL %s", url)

	// For GET requests we do not send a request body; include any filtering
	// information via query params if needed. Ignore args.Payload here.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	if v := os.Getenv("AUTH_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("AUTH_HEADER_VALUE"))
	}
	if v := os.Getenv("TENANT_HEADER_NAME"); v != "" {
		req.Header.Set(v, os.Getenv("TENANT_HEADER_VALUE"))
	}
	if args.IdempotencyKey != nil && *args.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", *args.IdempotencyKey)
	}
	req.Header.Set("X-Client", "mcp-report-server-go/real-appraisal-tool")
	//log the request for visibility
	log.Printf("invokeGetReportStatus: request headers: %v", req.Header)

	httpClient := &http.Client{Timeout: 15 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get report status: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var ebody any
		_ = json.NewDecoder(resp.Body).Decode(&ebody)
		return nil, fmt.Errorf("downstream %d: %v", resp.StatusCode, ebody)
	}

	var out ReportStatusResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if strings.TrimSpace(out.ReportID) == "" {
		return nil, fmt.Errorf("downstream ok but missing reportId")
	}
	// Log the returned report ID for visibility in server logs.
	log.Printf("get report status returned reportId=%s status=%s", out.ReportID, out.Status)
	// Log the returned uri for visibility in server logs.
	log.Printf("get report status returned uri=%s", out.URI)

	// Return the same shape back to the LLM client
	return out, nil
}

/* --------------------- Report API Interface -------------------- */
type ReportStatusResp struct {
	ID          int    `json:"id"`
	ReportID    string `json:"reportId"`
	AppraisalID int    `json:"appraisalId"`
	Status      string `json:"status"`
	URI         string `json:"uri"`
	Timestamp   string `json:"timestamp"`
}

type AppraisalGenerateResp struct {
	ReportID string `json:"reportId"`
}

type ReportTemplate struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	Description    string      `json:"description"`
	RequiredParams []ParamSpec `json:"required_params"`
	EstRuntimeSec  int         `json:"est_runtime_s"`
	Category       string      `json:"category"`
}

type ParamSpec struct {
	Key      string `json:"key"`
	Type     string `json:"type"` // string|number|date|enum|boolean
	Required bool   `json:"required"`
}

type Job struct {
	JobID             string        `json:"job_id"`
	Status            string        `json:"status"` // PENDING|NEEDS_CONFIRMATION|RUNNING|FAILED|COMPLETE|CANCELLED
	Progress          *Progress     `json:"progress,omitempty"`
	CostEstimate      *CostEstimate `json:"cost_estimate,omitempty"`
	Error             *JobError     `json:"error,omitempty"`
	ReportID          *string       `json:"report_id,omitempty"`
	StartedAt         *time.Time    `json:"started_at,omitempty"`
	UpdatedAt         *time.Time    `json:"updated_at,omitempty"`
	TemplateID        string        `json:"template_id"`
	OutputFormat      string        `json:"output_format"`
	RequiredApprovals []string      `json:"required_approvals,omitempty"`
}

type Progress struct {
	Pct     int    `json:"pct"`
	Message string `json:"message"`
}

type JobError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type CostEstimate struct {
	TimeSec int     `json:"time_s"`
	Dollar  float64 `json:"$"`
	Compute string  `json:"compute"`
}

type ReportFile struct {
	ReportID  string `json:"reportId"`
	Filename  string `json:"filename"`
	MIME      string `json:"mime"`
	SizeBytes int64  `json:"size_bytes"`
	// One of:
	DownloadURL  *string `json:"download_url,omitempty"`
	InlineBase64 *string `json:"inline_data_base64,omitempty"`
}

type ReportListItem struct {
	ReportID   string    `json:"reportId"`
	TemplateID string    `json:"template_id"`
	CreatedAt  time.Time `json:"created_at"`
	Status     string    `json:"status"`
	Owner      string    `json:"owner"`
	Format     string    `json:"format"`
}

type GenerateOpts struct {
	TemplateID string
	Params     map[string]any
	Format     string
	Priority   string
	DryRun     bool
	IdemKey    string
}

type ReportAPI interface {
	ListTemplates(ctx any, category *string) ([]ReportTemplate, error)
	GenerateReport(ctx any, opts GenerateOpts) (Job, error)
	ConfirmJob(ctx any, jobID string) (Job, error)
	GetReportStatus(ctx any, reportId string) (Job, error)
	FetchReport(ctx any, jobID string, reportID string, inline bool) (ReportFile, error)
	CancelJob(ctx any, jobID string) error
	ListReports(ctx any, since *string, limit int) ([]ReportListItem, error)
}

// Replace ErrNeedsConfirmation/ErrInvalidParams to map your real API semantics.
var (
	ErrNeedsConfirmation = errors.New("needs confirmation")
	ErrInvalidParams     = errors.New("invalid params")
)

/* ------------------------ Mock Client -------------------------- */

type MockReportAPI struct {
	mu        sync.Mutex
	templates []ReportTemplate
	jobs      map[string]Job
	reports   map[string]ReportFile
}

// GetReportStatus implements [ReportAPI].
func (m *MockReportAPI) GetReportStatus(ctx any, reportId string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	//log reportId being looked up for visibility
	log.Printf("MockReportAPI: GetReportStatus called for reportId=%s", reportId)

	// First, look for a job that produced this reportId
	for _, j := range m.jobs {
		if j.ReportID != nil && *j.ReportID == reportId {
			return j, nil
		}
	}

	// If we have the report file but not the job (e.g., prepopulated), synthesize a Job with COMPLETE
	if _, ok := m.reports[reportId]; ok {
		now := time.Now().UTC()
		rpt := Job{
			JobID:     "", // unknown
			Status:    "COMPLETE",
			ReportID:  &reportId,
			Progress:  &Progress{Pct: 100, Message: "Done"},
			StartedAt: &now,
			UpdatedAt: &now,
		}
		return rpt, nil
	}

	return Job{}, errors.New("report not found")
}

func NewMockReportAPI() *MockReportAPI {
	return &MockReportAPI{
		templates: []ReportTemplate{
			{
				ID:          "sales_by_region",
				Name:        "Sales by Region",
				Description: "Aggregates sales totals and charts by region & timeframe.",
				RequiredParams: []ParamSpec{
					{Key: "from", Type: "date", Required: true},
					{Key: "to", Type: "date", Required: true},
					{Key: "region", Type: "enum", Required: true},
				},
				EstRuntimeSec: 30,
				Category:      "sales",
			},
			{
				ID:          "inventory_turnover",
				Name:        "Inventory Turnover",
				Description: "SKU-level turnover report.",
				RequiredParams: []ParamSpec{
					{Key: "from", Type: "date", Required: true},
					{Key: "to", Type: "date", Required: true},
				},
				EstRuntimeSec: 45,
				Category:      "ops",
			},
		},
		jobs:    map[string]Job{},
		reports: map[string]ReportFile{},
	}
}

func (m *MockReportAPI) ListTemplates(ctx any, category *string) ([]ReportTemplate, error) {
	if category == nil || *category == "" {
		return m.templates, nil
	}
	var out []ReportTemplate
	for _, t := range m.templates {
		if strings.EqualFold(t.Category, *category) {
			out = append(out, t)
		}
	}
	return out, nil
}

func (m *MockReportAPI) GenerateReport(ctx any, opts GenerateOpts) (Job, error) {
	// Minimal validation
	if opts.TemplateID == "" {
		return Job{}, ErrInvalidParams
	}
	now := time.Now().UTC()
	jobID := "job_" + strconv.FormatInt(now.UnixNano(), 36)
	status := "PENDING"
	requiredApprovals := []string(nil)
	if opts.DryRun {
		status = "NEEDS_CONFIRMATION"
		requiredApprovals = []string{"cost_over_threshold"}
	}
	job := Job{
		JobID:             jobID,
		Status:            status,
		TemplateID:        opts.TemplateID,
		OutputFormat:      opts.Format,
		CostEstimate:      &CostEstimate{TimeSec: 42, Dollar: 0.12, Compute: "medium"},
		RequiredApprovals: requiredApprovals,
		StartedAt:         &now,
		UpdatedAt:         &now,
		Progress:          &Progress{Pct: 0, Message: "Queued"},
	}
	m.mu.Lock()
	m.jobs[jobID] = job
	m.mu.Unlock()
	return job, nil
}

func (m *MockReportAPI) ConfirmJob(ctx any, jobID string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, errors.New("job not found")
	}
	if j.Status != "NEEDS_CONFIRMATION" && j.Status != "PENDING" {
		return Job{}, errors.New("job not confirmable")
	}
	j.Status = "RUNNING"
	now := time.Now().UTC()
	j.UpdatedAt = &now
	j.Progress = &Progress{Pct: 10, Message: "Starting"}
	m.jobs[jobID] = j

	// Simulate completion after a short delay in background
	go func() {
		time.Sleep(600 * time.Millisecond)
		m.mu.Lock()
		defer m.mu.Unlock()
		j2 := m.jobs[jobID]
		repID := "rpt_" + strconv.FormatInt(time.Now().UTC().UnixNano(), 36)
		file := ReportFile{
			ReportID:  repID,
			Filename:  j2.TemplateID + "." + extFor(j2.OutputFormat),
			MIME:      mimeFor(j2.OutputFormat),
			SizeBytes: 128 * 1024,
		}
		// For demo, inline tiny payload
		inline := base64.StdEncoding.EncodeToString([]byte("demo file bytes"))
		file.InlineBase64 = &inline
		m.reports[repID] = file

		now2 := time.Now().UTC()
		j2.Status = "COMPLETE"
		j2.ReportID = &repID
		j2.Progress = &Progress{Pct: 100, Message: "Done"}
		j2.UpdatedAt = &now2
		m.jobs[jobID] = j2
	}()
	return j, nil
}

// func (m *MockReportAPI) GetReportStatus(ctx any, jobID string) (Job, error) {
// 	m.mu.Lock()
// 	defer m.mu.Unlock()
// 	j, ok := m.jobs[jobID]
// 	if !ok {
// 		return Job{}, errors.New("job not found")
// 	}
// 	return j, nil
// }

func (m *MockReportAPI) FetchReport(ctx any, jobID string, reportID string, inline bool) (ReportFile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if reportID == "" {
		j, ok := m.jobs[jobID]
		if !ok {
			return ReportFile{}, errors.New("job not found")
		}
		if j.ReportID == nil {
			return ReportFile{}, errors.New("report not ready")
		}
		reportID = *j.ReportID
	}
	f, ok := m.reports[reportID]
	if !ok {
		return ReportFile{}, errors.New("report not found")
	}
	if inline {
		return f, nil
	}
	// return a fake signed URL
	u := "https://signed.example.com/" + reportID + "?sig=demo"
	f.DownloadURL = &u
	f.InlineBase64 = nil
	return f, nil
}

func (m *MockReportAPI) CancelJob(ctx any, jobID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[jobID]
	if !ok {
		return errors.New("job not found")
	}
	if j.Status == "COMPLETE" || j.Status == "FAILED" || j.Status == "CANCELLED" {
		return errors.New("job final already")
	}
	j.Status = "CANCELLED"
	now := time.Now().UTC()
	j.UpdatedAt = &now
	j.Progress = &Progress{Pct: j.Progress.Pct, Message: "Cancelled"}
	m.jobs[jobID] = j
	return nil
}

func (m *MockReportAPI) ListReports(ctx any, since *string, limit int) ([]ReportListItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []ReportListItem{}
	for id, rf := range m.reports {
		created := time.Now().UTC().Add(-1 * time.Hour)
		out = append(out, ReportListItem{
			ReportID:   id,
			TemplateID: strings.TrimSuffix(rf.Filename, "."+extFromFilename(rf.Filename)),
			CreatedAt:  created,
			Status:     "COMPLETE",
			Owner:      "demo-user",
			Format:     extFromFilename(rf.Filename),
		})
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

/* ----------------------- Utilities ----------------------------- */

func writeOK(w http.ResponseWriter, tool string, result interface{}) {
	writeJSON(w, http.StatusOK, CallResponseOK{OK: true, Tool: tool, Result: result})
}

func writeErr(w http.ResponseWriter, tool string, code int, msg string, detail interface{}) {
	writeJSON(w, code, CallResponseErr{OK: false, Tool: tool, Error: msg, Detail: detail})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func strPtrOr(p *string, def string) string {
	if p != nil && *p != "" {
		return *p
	}
	return def
}
func boolPtrOr(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}
func intPtrOr(p *int, def int) int {
	if p != nil {
		return *p
	}
	return def
}
func ptrVal(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func extFor(format string) string {
	switch strings.ToLower(format) {
	case "xlsx":
		return "xlsx"
	case "csv":
		return "csv"
	default:
		return "pdf"
	}
}
func mimeFor(format string) string {
	switch strings.ToLower(format) {
	case "xlsx":
		return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "csv":
		return "text/csv"
	default:
		return "application/pdf"
	}
}
func extFromFilename(name string) string {
	i := strings.LastIndexByte(name, '.')
	if i < 0 {
		return ""
	}
	return name[i+1:]
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start).Truncate(time.Millisecond))
	})
}

/* ---------------- Wire-in your real API here -------------------

type RealReportAPIClient struct {
	// e.g., baseURL, http.Client, auth token, tenant id, etc.
}

func NewRealReportAPIClient(baseURL, token string) *RealReportAPIClient {
	return &RealReportAPIClient{/*...*/ //}
//}

// Implement the ReportAPI interface by translating each call
// into your real backend REST/RPC calls, mapping request/response
// types to the structs above.

//------------------------------------------------------------------ */
