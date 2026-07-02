package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	testMetrics     *Metrics
	testMetricsOnce sync.Once
)

func getTestMetrics() *Metrics {
	testMetricsOnce.Do(func() {
		testMetrics = NewMetrics()
	})
	return testMetrics
}

// ---------------------------------------------------------------------------
// Mocks
// ---------------------------------------------------------------------------

// mockRateLimiter allows configuring Allow responses per sensor.
type mockRateLimiter struct {
	allowFn func(sensorID string) bool
}

func (m *mockRateLimiter) Allow(sensorID string) bool {
	if m.allowFn != nil {
		return m.allowFn(sensorID)
	}
	return true
}

func (m *mockRateLimiter) Close() {}

// mockBuffer captures added readings for inspection.
type mockBuffer struct {
	readings []Reading
	closed   bool
}

func (m *mockBuffer) Add(r Reading) {
	m.readings = append(m.readings, r)
}

func (m *mockBuffer) Close() {
	m.closed = true
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newTestServer(cfg Config, rl RateLimiter, buf Buffer) (*httptest.Server, *Handler) {
	m := getTestMetrics()
	h := NewHandler(cfg, rl, buf, m)
	h.nowFn = func() time.Time { return baseNow } // pin clock for deterministic tests
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return httptest.NewServer(mux), h
}

// ---------------------------------------------------------------------------
// Test: Valid batch → 200, all accepted
// ---------------------------------------------------------------------------

func TestHandler_ValidBatch(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxBatchSize = 10

	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{"readings": [{"sensor_id":"s-01","metric":"pm25","value":35.2,"timestamp":"2024-06-15T14:30:00Z"}]}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var ir IngestResponse
	if err := json.NewDecoder(resp.Body).Decode(&ir); err != nil {
		t.Fatal(err)
	}

	if ir.Accepted != 1 {
		t.Errorf("accepted = %d, want 1", ir.Accepted)
	}
	if ir.Rejected != 0 {
		t.Errorf("rejected = %d, want 0", ir.Rejected)
	}
	if len(ir.Errors) != 0 {
		t.Errorf("errors = %d, want 0", len(ir.Errors))
	}
	if len(buf.readings) != 1 {
		t.Errorf("buffer size = %d, want 1", len(buf.readings))
	}
}

// ---------------------------------------------------------------------------
// Test: Mixed valid/invalid → 200, partial acceptance
// ---------------------------------------------------------------------------

func TestHandler_MixedBatch(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxBatchSize = 10

	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{
		"readings": [
			{"sensor_id":"s-01","metric":"pm25","value":35.2,"timestamp":"2024-06-15T14:30:00Z"},
			{"sensor_id":"s-02","metric":"pm25","value":-1,"timestamp":"2024-06-15T14:30:00Z"},
			{"sensor_id":"s-03","metric":"pm25","value":50,"timestamp":"2024-06-15T14:30:00Z"}
		]
	}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var ir IngestResponse
	if err := json.NewDecoder(resp.Body).Decode(&ir); err != nil {
		t.Fatal(err)
	}

	if ir.Accepted != 2 {
		t.Errorf("accepted = %d, want 2", ir.Accepted)
	}
	if ir.Rejected != 1 {
		t.Errorf("rejected = %d, want 1", ir.Rejected)
	}
	if len(ir.Errors) != 1 {
		t.Fatalf("errors = %d, want 1", len(ir.Errors))
	}
	if ir.Errors[0].Index != 1 {
		t.Errorf("error index = %d, want 1", ir.Errors[0].Index)
	}
	if ir.Errors[0].Reason != "out_of_range" {
		t.Errorf("error reason = %q, want out_of_range", ir.Errors[0].Reason)
	}
}

// ---------------------------------------------------------------------------
// Test: Rate limited reading → rejected with rate_limited
// ---------------------------------------------------------------------------

func TestHandler_RateLimited(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxBatchSize = 10

	rl := &mockRateLimiter{
		allowFn: func(sensorID string) bool {
			return sensorID != "s-bad"
		},
	}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{
		"readings": [
			{"sensor_id":"s-ok","metric":"pm25","value":35.2,"timestamp":"2024-06-15T14:30:00Z"},
			{"sensor_id":"s-bad","metric":"pm25","value":35.2,"timestamp":"2024-06-15T14:30:00Z"}
		]
	}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var ir IngestResponse
	if err := json.NewDecoder(resp.Body).Decode(&ir); err != nil {
		t.Fatal(err)
	}

	if ir.Accepted != 1 {
		t.Errorf("accepted = %d, want 1", ir.Accepted)
	}
	if ir.Rejected != 1 {
		t.Errorf("rejected = %d, want 1", ir.Rejected)
	}
	if ir.Errors[0].Reason != "rate_limited" {
		t.Errorf("reason = %q, want rate_limited", ir.Errors[0].Reason)
	}
}

// ---------------------------------------------------------------------------
// Test: Oversized batch (> MAX_BATCH_SIZE) → 400
// ---------------------------------------------------------------------------

func TestHandler_OversizedBatch(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxBatchSize = 2

	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{
		"readings": [
			{"sensor_id":"s-01","metric":"pm25","value":1,"timestamp":"2024-06-15T14:30:00Z"},
			{"sensor_id":"s-02","metric":"pm25","value":2,"timestamp":"2024-06-15T14:30:00Z"},
			{"sensor_id":"s-03","metric":"pm25","value":3,"timestamp":"2024-06-15T14:30:00Z"}
		]
	}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}

	var ir IngestResponse
	_ = json.NewDecoder(resp.Body).Decode(&ir)
	if len(ir.Errors) == 0 || ir.Errors[0].Reason != "batch_too_large" {
		t.Errorf("expected batch_too_large error, got %+v", ir.Errors)
	}
}

// ---------------------------------------------------------------------------
// Test: Malformed JSON → 400
// ---------------------------------------------------------------------------

func TestHandler_MalformedJSON(t *testing.T) {
	cfg := DefaultConfig()
	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{not json}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}

	var ir IngestResponse
	_ = json.NewDecoder(resp.Body).Decode(&ir)
	if len(ir.Errors) == 0 || ir.Errors[0].Reason != "malformed_json" {
		t.Errorf("expected malformed_json error, got %+v", ir.Errors)
	}
}

// ---------------------------------------------------------------------------
// Test: Empty readings array → 200 with 0 accepted (not an error)
// ---------------------------------------------------------------------------

func TestHandler_EmptyBatch(t *testing.T) {
	cfg := DefaultConfig()
	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	body := `{"readings": []}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var ir IngestResponse
	if err := json.NewDecoder(resp.Body).Decode(&ir); err != nil {
		t.Fatal(err)
	}

	if ir.Accepted != 0 {
		t.Errorf("accepted = %d, want 0", ir.Accepted)
	}
	if ir.Rejected != 0 {
		t.Errorf("rejected = %d, want 0", ir.Rejected)
	}
}

// ---------------------------------------------------------------------------
// Test: Body exceeding MAX_BODY_BYTES → 413
// ---------------------------------------------------------------------------

func TestHandler_BodyTooLarge(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxBodyBytes = 50 // tiny limit

	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	// Create a body larger than 50 bytes.
	body := `{"readings": [{"sensor_id":"s-01","metric":"pm25","value":35.2,"timestamp":"2024-06-15T14:30:00Z"}]}`
	resp, err := ts.Client().Post(ts.URL+"/v1/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}

	var ir IngestResponse
	_ = json.NewDecoder(resp.Body).Decode(&ir)
	if len(ir.Errors) == 0 || ir.Errors[0].Reason != "body_too_large" {
		t.Errorf("expected body_too_large error, got %+v", ir.Errors)
	}
}

// ---------------------------------------------------------------------------
// Test: Healthz endpoint
// ---------------------------------------------------------------------------

func TestHandler_Healthz(t *testing.T) {
	cfg := DefaultConfig()
	rl := &mockRateLimiter{}
	buf := &mockBuffer{}

	ts, _ := newTestServer(cfg, rl, buf)
	defer ts.Close()

	resp, err := ts.Client().Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}
