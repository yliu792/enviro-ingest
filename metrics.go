package main

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds all Prometheus metric collectors.
type Metrics struct {
	// HTTP
	RequestsTotal   *prometheus.CounterVec
	RequestDuration *prometheus.HistogramVec

	// Readings
	ReadingsReceived prometheus.Counter
	ReadingsAccepted *prometheus.CounterVec
	ReadingsRejected *prometheus.CounterVec

	// Rate limiter
	RateLimiterBucketsActive prometheus.Gauge

	// Buffer
	BufferSize          prometheus.Gauge
	BufferFlushesTotal  *prometheus.CounterVec
	BufferFlushDuration prometheus.Histogram
	BufferFlushErrors   prometheus.Counter
	BufferDroppedTotal  prometheus.Counter
}

// NewMetrics registers all Prometheus metrics with the default registry.
func NewMetrics() *Metrics {
	m := &Metrics{
		RequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "enviro_ingest_http_requests_total",
				Help: "Total HTTP requests.",
			},
			[]string{"method", "path", "code"},
		),
		RequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "enviro_ingest_http_request_duration_seconds",
				Help:    "Request latency distribution.",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"method", "path"},
		),
		ReadingsReceived: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "enviro_ingest_readings_received_total",
				Help: "Total individual readings received.",
			},
		),
		ReadingsAccepted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "enviro_ingest_readings_accepted_total",
				Help: "Readings that passed validation.",
			},
			[]string{"metric"},
		),
		ReadingsRejected: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "enviro_ingest_readings_rejected_total",
				Help: "Readings rejected by validation or rate limiting.",
			},
			[]string{"reason"},
		),
		RateLimiterBucketsActive: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "enviro_ingest_rate_limiter_buckets_active",
				Help: "Current number of tracked sensor buckets.",
			},
		),
		BufferSize: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "enviro_ingest_buffer_size",
				Help: "Current readings in the write buffer.",
			},
		),
		BufferFlushesTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "enviro_ingest_buffer_flushes_total",
				Help: "Flushes by trigger type (size, timer).",
			},
			[]string{"trigger"},
		),
		BufferFlushDuration: prometheus.NewHistogram(
			prometheus.HistogramOpts{
				Name:    "enviro_ingest_buffer_flush_duration_seconds",
				Help:    "Time spent flushing to DB.",
				Buckets: prometheus.DefBuckets,
			},
		),
		BufferFlushErrors: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "enviro_ingest_buffer_flush_errors_total",
				Help: "Failed flush attempts.",
			},
		),
		BufferDroppedTotal: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "enviro_ingest_buffer_dropped_total",
				Help: "Readings dropped after max retries.",
			},
		),
	}

	prometheus.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.ReadingsReceived,
		m.ReadingsAccepted,
		m.ReadingsRejected,
		m.RateLimiterBucketsActive,
		m.BufferSize,
		m.BufferFlushesTotal,
		m.BufferFlushDuration,
		m.BufferFlushErrors,
		m.BufferDroppedTotal,
	)

	return m
}

// MetricsHandler returns an http.Handler for the Prometheus /metrics endpoint.
func MetricsHandler() http.Handler {
	return promhttp.Handler()
}
