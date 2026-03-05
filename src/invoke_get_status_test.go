package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestInvokeGetReportStatus(t *testing.T) {
	// expected JSON response the downstream service should return
	expected := map[string]any{
		"id":          1316,
		"reportId":    "8fa50246-3dbf-443b-8623-75c27db526f8",
		"appraisalId": 433,
		"status":      "READY",
		"uri":         "https://featurephotostore.s3.us-west-2.amazonaws.com/reports/CompPropsMap_8fa50246-3dbf-443b-8623-75c27db526f8_433.pdf",
		"timestamp":   "2025-12-31T02:02:42.458139Z",
	}

	// Start a local test server that returns the expected JSON for the status endpoint
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(expected)
	}))
	defer ts.Close()

	// Point the code at our test server
	os.Setenv("BASE_URL", ts.URL)

	// Prepare the args to pass to invokeGetReportStatus (use `reportId` key)
	args := map[string]any{"reportId": expected["reportId"]}
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}

	// Call the function under test
	got, err := invokeGetReportStatus(context.Background(), json.RawMessage(raw), nil)
	if err != nil {
		t.Fatalf("invokeGetReportStatus returned error: %v", err)
	}

	// The implementation decodes into ReportStatusResp, assert the key fields
	resp, ok := got.(ReportStatusResp)
	if !ok {
		t.Fatalf("unexpected return type: %T", got)
	}
	if resp.ReportID != expected["reportId"] {
		t.Fatalf("reportId mismatch: want %v, got %v", expected["reportId"], resp.ReportID)
	}
	if resp.Status != expected["status"] {
		t.Fatalf("status mismatch: want %v, got %v", expected["status"], resp.Status)
	}

	t.Logf("invokeGetReportStatus decoded: %+v", resp)
}
