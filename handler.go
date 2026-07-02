package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"
)

// IngestRequest is the JSON body for POST /v1/ingest.
type IngestRequest struct {
	Readings []Reading `json:"readings"`
}

// Handler processes HTTP requests for the ingestion endpoint.
type Handler struct {
	config      Config
	rateLimiter RateLimiter
	buffer      Buffer
	metrics     *Metrics
	lastKnown   sync.Map // key: "sensorID:metric" → Reading
	nowFn       func() time.Time
}

// NewHandler creates a Handler wired with the given components.
func NewHandler(cfg Config, rl RateLimiter, buf Buffer, m *Metrics) *Handler {
	return &Handler{
		config:      cfg,
		rateLimiter: rl,
		buffer:      buf,
		metrics:     m,
		nowFn:       time.Now,
	}
}

// RegisterRoutes attaches the handler's routes to an http.ServeMux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/ingest", h.handleIngest)
	mux.HandleFunc("GET /healthz", h.handleHealthz)
}

// handleHealthz returns a simple liveness probe.
func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleIngest processes a batch of sensor readings.
func (h *Handler) handleIngest(w http.ResponseWriter, r *http.Request) {
	// Enforce body size limit.
	r.Body = http.MaxBytesReader(w, r.Body, h.config.MaxBodyBytes)

	var req IngestRequest
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil {
		if isMaxBytesError(err) {
			writeJSON(w, http.StatusRequestEntityTooLarge, IngestResponse{
				Errors: []IngestError{{
					Reason: "body_too_large",
					Detail: "request body exceeds maximum size",
				}},
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, IngestResponse{
			Errors: []IngestError{{
				Reason: "malformed_json",
				Detail: err.Error(),
			}},
		})
		return
	}

	// Enforce batch size limit.
	if len(req.Readings) > h.config.MaxBatchSize {
		writeJSON(w, http.StatusBadRequest, IngestResponse{
			Errors: []IngestError{{
				Reason: "batch_too_large",
				Detail: "number of readings exceeds maximum batch size",
			}},
		})
		return
	}

	h.metrics.ReadingsReceived.Add(float64(len(req.Readings)))

	now := h.nowFn()
	resp := IngestResponse{
		Errors: make([]IngestError, 0),
	}

	for i, reading := range req.Readings {
		// Rate limit.
		if !h.rateLimiter.Allow(reading.SensorID) {
			resp.Rejected++
			resp.Errors = append(resp.Errors, IngestError{
				Index:    i,
				SensorID: reading.SensorID,
				Reason:   "rate_limited",
			})
			h.metrics.ReadingsRejected.WithLabelValues("rate_limited").Inc()
			continue
		}

		// Validation.
		lastKey := reading.SensorID + ":" + reading.Metric
		lastVal, _ := h.lastKnown.Load(lastKey)
		var lastKnown *Reading
		if lastVal != nil {
			lk := lastVal.(Reading)
			lastKnown = &lk
		}

		vr := Validate(reading, lastKnown, now, h.config.StalenessWindow, h.config.FutureTolerance)
		if !vr.Valid {
			resp.Rejected++
			resp.Errors = append(resp.Errors, IngestError{
				Index:    i,
				SensorID: reading.SensorID,
				Reason:   vr.Reason,
				Detail:   vr.Detail,
			})
			h.metrics.ReadingsRejected.WithLabelValues(vr.Reason).Inc()
			continue
		}

		// Accepted — update last-known and buffer.
		h.lastKnown.Store(lastKey, reading)
		h.buffer.Add(reading)
		resp.Accepted++
		h.metrics.ReadingsAccepted.WithLabelValues(reading.Metric).Inc()
	}

	writeJSON(w, http.StatusOK, resp)
}

// writeJSON serializes v as JSON and writes it to the response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("ERROR: failed to write JSON response: %v", err)
	}
}

// isMaxBytesError checks whether an error came from http.MaxBytesReader.
func isMaxBytesError(err error) bool {
	_, ok := err.(*http.MaxBytesError)
	return ok
}
