package main

import (
	"time"
)

// Reading represents a single environmental sensor reading.
type Reading struct {
	SensorID  string            `json:"sensor_id"`
	Metric    string            `json:"metric"`
	Value     float64           `json:"value"`
	Timestamp time.Time         `json:"timestamp"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// ValidationResult is the outcome of validating a single Reading.
type ValidationResult struct {
	Valid  bool   `json:"valid"`
	Reason string `json:"reason,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// IngestError describes why a single reading in a batch was rejected.
type IngestError struct {
	Index    int    `json:"index"`
	SensorID string `json:"sensor_id"`
	Reason   string `json:"reason"`
	Detail   string `json:"detail,omitempty"`
}

// IngestResponse is the JSON response returned by POST /v1/ingest.
type IngestResponse struct {
	Accepted int           `json:"accepted"`
	Rejected int           `json:"rejected"`
	Errors   []IngestError `json:"errors"`
}

// SpikeType discriminates between percentage-based and absolute-delta spike detection.
type SpikeType int

const (
	SpikePercent  SpikeType = iota // percentage change
	SpikeAbsolute                  // absolute delta
)

// MetricSpec defines the constraints for a single environmental metric.
type MetricSpec struct {
	Key            string    // canonical metric key (e.g. "pm25")
	Description    string    // human-readable description
	Unit           string    // e.g. "µg/m³", "ppm", "°C"
	ValidMin       float64   // inclusive lower bound
	ValidMax       float64   // inclusive upper bound
	SpikeThreshold float64   // either percentage (200 = 200%) or absolute delta
	SpikeType      SpikeType // how to interpret SpikeThreshold
}

// MetricRegistry holds the specs for all supported metrics.
// Populated in the init block below and treated as read-only thereafter.
var MetricRegistry = make(map[string]MetricSpec)

func init() {
	for _, m := range []MetricSpec{
		{Key: "pm25", Description: "Fine particulate matter", Unit: "µg/m³", ValidMin: 0, ValidMax: 1000, SpikeThreshold: 300, SpikeType: SpikePercent},
		{Key: "pm10", Description: "Coarse particulate matter", Unit: "µg/m³", ValidMin: 0, ValidMax: 2000, SpikeThreshold: 300, SpikeType: SpikePercent},
		{Key: "co", Description: "Carbon monoxide", Unit: "ppm", ValidMin: 0, ValidMax: 500, SpikeThreshold: 200, SpikeType: SpikePercent},
		{Key: "no2", Description: "Nitrogen dioxide", Unit: "ppb", ValidMin: 0, ValidMax: 2000, SpikeThreshold: 250, SpikeType: SpikePercent},
		{Key: "so2", Description: "Sulfur dioxide", Unit: "ppb", ValidMin: 0, ValidMax: 1500, SpikeThreshold: 250, SpikeType: SpikePercent},
		{Key: "o3", Description: "Ozone", Unit: "ppb", ValidMin: 0, ValidMax: 600, SpikeThreshold: 200, SpikeType: SpikePercent},
		{Key: "temp", Description: "Temperature", Unit: "°C", ValidMin: -60, ValidMax: 60, SpikeThreshold: 5, SpikeType: SpikeAbsolute},
		{Key: "humidity", Description: "Relative humidity", Unit: "%", ValidMin: 0, ValidMax: 100, SpikeThreshold: 100, SpikeType: SpikePercent},
		{Key: "do", Description: "Dissolved oxygen", Unit: "mg/L", ValidMin: 0, ValidMax: 20, SpikeThreshold: 150, SpikeType: SpikePercent},
		{Key: "ph", Description: "pH level", Unit: "", ValidMin: 0, ValidMax: 14, SpikeThreshold: 2, SpikeType: SpikeAbsolute},
	} {
		MetricRegistry[m.Key] = m
	}
}

// Validation error reasons (used in ValidationResult.Reason).
const (
	ReasonOutOfRange      = "out_of_range"
	ReasonSpikeDetected   = "spike_detected"
	ReasonStaleTimestamp  = "stale_timestamp"
	ReasonFutureTimestamp = "future_timestamp"
	ReasonUnknownMetric   = "unknown_metric"
)

// Config holds all runtime configuration, parsed from environment variables.
type Config struct {
	ListenAddr          string
	MetricsAddr         string
	DBURL               string
	DBMaxConns          int
	MaxBatchSize        int
	MaxBodyBytes        int64
	RateLimitCapacity   int
	RateLimitRefillSec  int
	RateLimitEvictTTL   time.Duration
	StalenessWindow     time.Duration
	FutureTolerance     time.Duration
	BufferMaxSize       int
	BufferFlushInterval time.Duration
	BufferMaxRetries    int
	ShutdownTimeout     time.Duration
}

// DefaultConfig returns a Config populated with the documented defaults.
func DefaultConfig() Config {
	return Config{
		ListenAddr:          ":8080",
		MetricsAddr:         ":9090",
		DBURL:               "",
		DBMaxConns:          5,
		MaxBatchSize:        1000,
		MaxBodyBytes:        5 * 1024 * 1024,
		RateLimitCapacity:   100,
		RateLimitRefillSec:  10,
		RateLimitEvictTTL:   1 * time.Hour,
		StalenessWindow:     30 * time.Minute,
		FutureTolerance:     1 * time.Minute,
		BufferMaxSize:       500,
		BufferFlushInterval: 5 * time.Second,
		BufferMaxRetries:    3,
		ShutdownTimeout:     15 * time.Second,
	}
}
