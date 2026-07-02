package main

import (
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func ts(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// baseNow is a fixed reference point for staleness/future tests.
var baseNow = ts("2024-06-15T14:30:00Z")

// ---------------------------------------------------------------------------
// Test: MetricRegistry
// ---------------------------------------------------------------------------

func TestMetricRegistry_Size(t *testing.T) {
	if len(MetricRegistry) != 10 {
		t.Fatalf("expected 10 metrics, got %d", len(MetricRegistry))
	}
}

func TestMetricRegistry_TempSpikeType(t *testing.T) {
	spec, ok := MetricRegistry["temp"]
	if !ok {
		t.Fatal("temp not in registry")
	}
	if spec.SpikeType != SpikeAbsolute {
		t.Errorf("temp spike type = %v, want SpikeAbsolute", spec.SpikeType)
	}
	if spec.SpikeThreshold != 5 {
		t.Errorf("temp spike threshold = %v, want 5", spec.SpikeThreshold)
	}
}

func TestMetricRegistry_pHSpikeType(t *testing.T) {
	spec, ok := MetricRegistry["ph"]
	if !ok {
		t.Fatal("ph not in registry")
	}
	if spec.SpikeType != SpikeAbsolute {
		t.Errorf("ph spike type = %v, want SpikeAbsolute", spec.SpikeType)
	}
	if spec.SpikeThreshold != 2 {
		t.Errorf("ph spike threshold = %v, want 2", spec.SpikeThreshold)
	}
}

// ---------------------------------------------------------------------------
// Test: Unknown Metric
// ---------------------------------------------------------------------------

func TestValidate_UnknownMetric(t *testing.T) {
	r := Reading{
		SensorID:  "s-01",
		Metric:    "benzene",
		Value:     1.0,
		Timestamp: baseNow,
	}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Valid {
		t.Error("expected invalid for unknown metric")
	}
	if res.Reason != ReasonUnknownMetric {
		t.Errorf("reason = %q, want %q", res.Reason, ReasonUnknownMetric)
	}
}

// ---------------------------------------------------------------------------
// Test: Range Check — per-metric cases (happy path, below-min, above-max)
// ---------------------------------------------------------------------------

func TestValidate_RangeCheck(t *testing.T) {
	tests := []struct {
		name     string
		metric   string
		value    float64
		min, max float64
		want     bool // valid?
	}{
		// --- pm25: [0, 1000] ---
		{"pm25_happy", "pm25", 35.2, 0, 1000, true},
		{"pm25_below_min", "pm25", -0.1, 0, 1000, false},
		{"pm25_at_min", "pm25", 0, 0, 1000, true},
		{"pm25_above_max", "pm25", 1000.1, 0, 1000, false},
		{"pm25_at_max", "pm25", 1000, 0, 1000, true},

		// --- pm10: [0, 2000] ---
		{"pm10_happy", "pm10", 500, 0, 2000, true},
		{"pm10_below_min", "pm10", -1, 0, 2000, false},
		{"pm10_above_max", "pm10", 2000.1, 0, 2000, false},

		// --- co: [0, 500] ---
		{"co_happy", "co", 10, 0, 500, true},
		{"co_below_min", "co", -0.5, 0, 500, false},
		{"co_above_max", "co", 500.1, 0, 500, false},

		// --- no2: [0, 2000] ---
		{"no2_happy", "no2", 150, 0, 2000, true},
		{"no2_below_min", "no2", -10, 0, 2000, false},
		{"no2_above_max", "no2", 2000.1, 0, 2000, false},

		// --- so2: [0, 1500] ---
		{"so2_happy", "so2", 200, 0, 1500, true},
		{"so2_below_min", "so2", -5, 0, 1500, false},
		{"so2_above_max", "so2", 1500.1, 0, 1500, false},

		// --- o3: [0, 600] ---
		{"o3_happy", "o3", 55, 0, 600, true},
		{"o3_below_min", "o3", -1, 0, 600, false},
		{"o3_above_max", "o3", 601, 0, 600, false},

		// --- temp: [-60, 60] ---
		{"temp_happy", "temp", 22.5, -60, 60, true},
		{"temp_below_min", "temp", -60.1, -60, 60, false},
		{"temp_at_min", "temp", -60, -60, 60, true},
		{"temp_above_max", "temp", 60.1, -60, 60, false},
		{"temp_at_max", "temp", 60, -60, 60, true},

		// --- humidity: [0, 100] ---
		{"humidity_happy", "humidity", 45, 0, 100, true},
		{"humidity_below_min", "humidity", -1, 0, 100, false},
		{"humidity_above_max", "humidity", 101, 0, 100, false},

		// --- do: [0, 20] ---
		{"do_happy", "do", 8.5, 0, 20, true},
		{"do_below_min", "do", -0.1, 0, 20, false},
		{"do_above_max", "do", 20.1, 0, 20, false},

		// --- ph: [0, 14] ---
		{"ph_happy", "ph", 7.0, 0, 14, true},
		{"ph_below_min", "ph", -0.1, 0, 14, false},
		{"ph_above_max", "ph", 14.1, 0, 14, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID:  "s-range",
				Metric:    tt.metric,
				Value:     tt.value,
				Timestamp: baseNow,
			}
			res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (reason=%q)", res.Valid, tt.want, res.Reason)
			}
			if !tt.want && res.Reason != ReasonOutOfRange {
				t.Errorf("reason = %q, want %q", res.Reason, ReasonOutOfRange)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test: Spike Detection — percentage-based metrics
// ---------------------------------------------------------------------------

func TestValidate_SpikePercent(t *testing.T) {
	tests := []struct {
		name    string
		metric  string
		last    float64
		current float64
		want    bool
	}{
		// pm25 threshold = 300%.  last=35.2 → max change = 35.2*3 = 105.6
		{"pm25_no_spike_small_change", "pm25", 35.2, 70.0, true},
		{"pm25_spike_above_threshold", "pm25", 35.2, 450.0, false},
		// Small base: 5 → 20.1 is 302% change, exceeds 300% threshold.
		{"pm25_spike_small_base", "pm25", 5.0, 20.1, false},
		{"pm25_at_threshold_boundary", "pm25", 35.2, 35.2 + 105.6, true}, // exactly 300%

		// co threshold = 200%. last=10 → max = 30
		{"co_no_spike", "co", 10.0, 29.0, true},
		{"co_spike", "co", 10.0, 31.0, false},

		// humidity threshold = 100%. last=40 → max = 80
		{"humidity_no_spike", "humidity", 40.0, 79.0, true},
		{"humidity_spike", "humidity", 40.0, 80.1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID:  "s-spike",
				Metric:    tt.metric,
				Value:     tt.current,
				Timestamp: baseNow,
			}
			last := &Reading{SensorID: "s-spike", Metric: tt.metric, Value: tt.last}
			res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (detail=%q)", res.Valid, tt.want, res.Detail)
			}
			if !tt.want && res.Reason != ReasonSpikeDetected {
				t.Errorf("reason = %q, want %q", res.Reason, ReasonSpikeDetected)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test: Spike Detection — absolute-delta metrics (temp, pH)
// ---------------------------------------------------------------------------

func TestValidate_SpikeAbsolute_Temp(t *testing.T) {
	// temp threshold = 5°C absolute delta
	tests := []struct {
		name    string
		last    float64
		current float64
		want    bool
	}{
		{"temp_no_spike_4deg", 20.0, 24.0, true},       // delta = 4, threshold = 5
		{"temp_spike_5_1deg", 20.0, 25.1, false},       // delta = 5.1
		{"temp_no_spike_5deg_exact", 20.0, 25.0, true}, // delta = 5 (not > threshold)
		{"temp_spike_neg_side", 20.0, 14.9, false},     // delta = 5.1
		{"temp_no_spike_neg_side", 20.0, 15.0, true},   // delta = 5
		{"temp_cross_zero_spike", -2.0, 4.0, false},    // delta = 6
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID: "s-temp", Metric: "temp", Value: tt.current, Timestamp: baseNow,
			}
			last := &Reading{SensorID: "s-temp", Metric: "temp", Value: tt.last}
			res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (detail=%q)", res.Valid, tt.want, res.Detail)
			}
		})
	}
}

func TestValidate_SpikeAbsolute_pH(t *testing.T) {
	// pH threshold = 2.0 absolute delta
	tests := []struct {
		name    string
		last    float64
		current float64
		want    bool
	}{
		{"ph_no_spike_1_9", 7.0, 8.9, true},
		{"ph_spike_2_1", 7.0, 9.1, false},
		{"ph_at_boundary", 7.0, 9.0, true},
		{"ph_neg_spike", 7.0, 4.9, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID: "s-ph", Metric: "ph", Value: tt.current, Timestamp: baseNow,
			}
			last := &Reading{SensorID: "s-ph", Metric: "ph", Value: tt.last}
			res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (detail=%q)", res.Valid, tt.want, res.Detail)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test: Spike Detection — no last-known (always passes spike check)
// ---------------------------------------------------------------------------

func TestValidate_NoLastKnown_AlwaysPassesSpike(t *testing.T) {
	// A reading with a huge value should still pass spike detection when
	// there is no last-known baseline. (Range check is separate.)
	r := Reading{
		SensorID: "s-new", Metric: "pm25", Value: 999, Timestamp: baseNow,
	}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if !res.Valid {
		t.Errorf("expected valid when no last-known; got reason=%q", res.Reason)
	}
}

// ---------------------------------------------------------------------------
// Test: Spike Detection — lastKnown.Value == 0 bypasses spike detection
// ---------------------------------------------------------------------------

func TestValidate_LastKnownZero_BypassesSpike(t *testing.T) {
	r := Reading{
		SensorID: "s-zero", Metric: "pm25", Value: 35.2, Timestamp: baseNow,
	}
	last := &Reading{SensorID: "s-zero", Metric: "pm25", Value: 0}
	res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
	if !res.Valid {
		t.Errorf("expected valid when lastKnown.Value == 0; got reason=%q", res.Reason)
	}
}

// ---------------------------------------------------------------------------
// Test: Staleness
// ---------------------------------------------------------------------------

func TestValidate_Staleness(t *testing.T) {
	window := 30 * time.Minute

	tests := []struct {
		name       string
		ts         time.Time
		want       bool
		wantReason string
	}{
		{"fresh_timestamp", baseNow, true, ""},
		{"29min_old", baseNow.Add(-29 * time.Minute), true, ""},
		{"exactly_30min_old", baseNow.Add(-30 * time.Minute), true, ""}, // not > window
		{"31min_old", baseNow.Add(-31 * time.Minute), false, ReasonStaleTimestamp},
		{"1hour_old", baseNow.Add(-1 * time.Hour), false, ReasonStaleTimestamp},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID: "s-stale", Metric: "pm25", Value: 35.2, Timestamp: tt.ts,
			}
			res := Validate(r, nil, baseNow, window, 1*time.Minute)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (reason=%q)", res.Valid, tt.want, res.Reason)
			}
			if tt.wantReason != "" && res.Reason != tt.wantReason {
				t.Errorf("reason = %q, want %q", res.Reason, tt.wantReason)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test: Future Timestamp
// ---------------------------------------------------------------------------

func TestValidate_FutureTimestamp(t *testing.T) {
	futureTol := 1 * time.Minute

	tests := []struct {
		name       string
		ts         time.Time
		want       bool
		wantReason string
	}{
		{"exact_now", baseNow, true, ""},
		{"30sec_ahead", baseNow.Add(30 * time.Second), true, ""},       // within tolerance
		{"exactly_1min_ahead", baseNow.Add(1 * time.Minute), true, ""}, // not > tolerance
		{"2min_ahead", baseNow.Add(2 * time.Minute), false, ReasonFutureTimestamp},
		{"1hour_ahead", baseNow.Add(1 * time.Hour), false, ReasonFutureTimestamp},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Reading{
				SensorID: "s-future", Metric: "pm25", Value: 35.2, Timestamp: tt.ts,
			}
			res := Validate(r, nil, baseNow, 30*time.Minute, futureTol)
			if res.Valid != tt.want {
				t.Errorf("valid = %v, want %v (reason=%q)", res.Valid, tt.want, res.Reason)
			}
			if tt.wantReason != "" && res.Reason != tt.wantReason {
				t.Errorf("reason = %q, want %q", res.Reason, tt.wantReason)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Test: Short-circuit behavior — first failing check wins
// ---------------------------------------------------------------------------

func TestValidate_ShortCircuit_RangeBeforeSpike(t *testing.T) {
	// Out of range AND would spike, but range check fires first.
	r := Reading{
		SensorID: "s-sc", Metric: "pm25", Value: 2000, Timestamp: baseNow,
	}
	last := &Reading{SensorID: "s-sc", Metric: "pm25", Value: 35.2}
	res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Valid {
		t.Error("expected invalid")
	}
	if res.Reason != ReasonOutOfRange {
		t.Errorf("reason = %q, want %q (range should short-circuit before spike)",
			res.Reason, ReasonOutOfRange)
	}
}

func TestValidate_ShortCircuit_SpikeBeforeStaleness(t *testing.T) {
	// Will spike AND is stale, but spike check fires first.
	r := Reading{
		SensorID: "s-sc2", Metric: "pm25", Value: 450,
		Timestamp: baseNow.Add(-31 * time.Minute), // stale
	}
	last := &Reading{SensorID: "s-sc2", Metric: "pm25", Value: 35.2}
	res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Valid {
		t.Error("expected invalid")
	}
	if res.Reason != ReasonSpikeDetected {
		t.Errorf("reason = %q, want %q (spike should short-circuit before staleness)",
			res.Reason, ReasonSpikeDetected)
	}
}

// ---------------------------------------------------------------------------
// Test: ValidationResult detail strings
// ---------------------------------------------------------------------------

func TestValidate_DetailString_OutOfRange(t *testing.T) {
	r := Reading{SensorID: "s-d", Metric: "ph", Value: 15, Timestamp: baseNow}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Detail == "" {
		t.Error("expected non-empty detail for out_of_range")
	}
}

func TestValidate_DetailString_SpikeDetected(t *testing.T) {
	r := Reading{SensorID: "s-d", Metric: "pm25", Value: 450, Timestamp: baseNow}
	last := &Reading{SensorID: "s-d", Metric: "pm25", Value: 35.2}
	res := Validate(r, last, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Detail == "" {
		t.Error("expected non-empty detail for spike_detected")
	}
}

func TestValidate_DetailString_Stale(t *testing.T) {
	r := Reading{SensorID: "s-d", Metric: "pm25", Value: 35.2,
		Timestamp: baseNow.Add(-31 * time.Minute)}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Detail == "" {
		t.Error("expected non-empty detail for stale_timestamp")
	}
}

func TestValidate_DetailString_Future(t *testing.T) {
	r := Reading{SensorID: "s-d", Metric: "pm25", Value: 35.2,
		Timestamp: baseNow.Add(2 * time.Minute)}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Detail == "" {
		t.Error("expected non-empty detail for future_timestamp")
	}
}

func TestValidate_DetailString_UnknownMetric(t *testing.T) {
	r := Reading{SensorID: "s-d", Metric: "xyz", Value: 1, Timestamp: baseNow}
	res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
	if res.Detail == "" {
		t.Error("expected non-empty detail for unknown_metric")
	}
}

// ---------------------------------------------------------------------------
// Test: All 10 metrics pass with a reasonable value (happy path sweep)
// ---------------------------------------------------------------------------

func TestValidate_AllMetricsHappyPath(t *testing.T) {
	values := map[string]float64{
		"pm25":     35.2,
		"pm10":     50.0,
		"co":       1.5,
		"no2":      80.0,
		"so2":      20.0,
		"o3":       55.0,
		"temp":     22.5,
		"humidity": 45.0,
		"do":       8.5,
		"ph":       7.0,
	}

	for metric, val := range values {
		r := Reading{
			SensorID: "s-sweep", Metric: metric, Value: val, Timestamp: baseNow,
		}
		res := Validate(r, nil, baseNow, 30*time.Minute, 1*time.Minute)
		if !res.Valid {
			t.Errorf("metric %s (value %v): expected valid, got reason=%q detail=%q",
				metric, val, res.Reason, res.Detail)
		}
	}
}

// ---------------------------------------------------------------------------
// Test: DefaultConfig values match the design doc
// ---------------------------------------------------------------------------

func TestDefaultConfig_MatchesSpec(t *testing.T) {
	c := DefaultConfig()

	checks := []struct {
		field string
		got   any
		want  any
	}{
		{"ListenAddr", c.ListenAddr, ":8080"},
		{"MetricsAddr", c.MetricsAddr, ":9090"},
		{"DBMaxConns", c.DBMaxConns, 5},
		{"MaxBatchSize", c.MaxBatchSize, 1000},
		{"MaxBodyBytes", c.MaxBodyBytes, int64(5 * 1024 * 1024)},
		{"RateLimitCapacity", c.RateLimitCapacity, 100},
		{"RateLimitRefillSec", c.RateLimitRefillSec, 10},
		{"RateLimitEvictTTL", c.RateLimitEvictTTL, 1 * time.Hour},
		{"StalenessWindow", c.StalenessWindow, 30 * time.Minute},
		{"FutureTolerance", c.FutureTolerance, 1 * time.Minute},
		{"BufferMaxSize", c.BufferMaxSize, 500},
		{"BufferFlushInterval", c.BufferFlushInterval, 5 * time.Second},
		{"BufferMaxRetries", c.BufferMaxRetries, 3},
		{"ShutdownTimeout", c.ShutdownTimeout, 15 * time.Second},
	}

	for _, check := range checks {
		if check.got != check.want {
			t.Errorf("%s = %v, want %v", check.field, check.got, check.want)
		}
	}
}
