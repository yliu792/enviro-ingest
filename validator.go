package main

import (
	"fmt"
	"math"
	"time"
)

// Validate runs all quality checks on a reading.
//
// Checks are executed in order, short-circuiting on the first failure:
//  1. Metric lookup — reject unknown metrics.
//  2. Range check — reject values outside [min, max].
//  3. Spike detection — if lastKnown is provided, reject anomalous changes.
//  4. Staleness check — reject timestamps too far in the past or future.
//
// Parameters:
//   - reading: the reading to validate.
//   - lastKnown: the last accepted reading for this sensor+metric pair (nil if
//     none).
//   - now: the server's current time (injected for testability).
//   - stalenessWindow: maximum age before a timestamp is considered stale.
//   - futureTolerance: maximum future drift allowed.
func Validate(
	reading Reading,
	lastKnown *Reading,
	now time.Time,
	stalenessWindow time.Duration,
	futureTolerance time.Duration,
) ValidationResult {
	// 1. Metric lookup.
	spec, ok := MetricRegistry[reading.Metric]
	if !ok {
		return ValidationResult{
			Valid:  false,
			Reason: ReasonUnknownMetric,
			Detail: fmt.Sprintf("metric %q is not supported", reading.Metric),
		}
	}

	// 2. Range check.
	if reading.Value < spec.ValidMin || reading.Value > spec.ValidMax {
		return ValidationResult{
			Valid:  false,
			Reason: ReasonOutOfRange,
			Detail: fmt.Sprintf(
				"%s: value %.1f outside [%.1f, %.1f]",
				reading.Metric, reading.Value, spec.ValidMin, spec.ValidMax,
			),
		}
	}

	// 3. Spike detection.
	if lastKnown != nil && lastKnown.Value != 0 {
		exceeded := false
		detail := ""

		switch spec.SpikeType {
		case SpikeAbsolute:
			delta := math.Abs(reading.Value - lastKnown.Value)
			if delta > spec.SpikeThreshold {
				exceeded = true
				detail = fmt.Sprintf(
					"%s: %.1f vs last %.1f (delta %.1f, threshold %.1f)",
					reading.Metric, reading.Value, lastKnown.Value,
					delta, spec.SpikeThreshold,
				)
			}

		case SpikePercent:
			change := math.Abs(reading.Value-lastKnown.Value) / math.Abs(lastKnown.Value) * 100
			if change > spec.SpikeThreshold {
				exceeded = true
				detail = fmt.Sprintf(
					"%s: %.1f vs last %.1f (%.0f%% change, threshold %.0f%%)",
					reading.Metric, reading.Value, lastKnown.Value,
					change, spec.SpikeThreshold,
				)
			}
		}

		if exceeded {
			return ValidationResult{
				Valid:  false,
				Reason: ReasonSpikeDetected,
				Detail: detail,
			}
		}
	}

	// 4. Staleness check.
	diff := now.Sub(reading.Timestamp)
	if reading.Timestamp.After(now) {
		// Future timestamp.
		if diff < 0 {
			// diff is negative when reading is in the future; compute forward drift.
			forwardDrift := reading.Timestamp.Sub(now)
			if forwardDrift > futureTolerance {
				return ValidationResult{
					Valid:  false,
					Reason: ReasonFutureTimestamp,
					Detail: fmt.Sprintf(
						"timestamp %s ahead of server time (threshold %s)",
						forwardDrift.Truncate(time.Second),
						futureTolerance,
					),
				}
			}
		}
	} else {
		// Past timestamp — check staleness.
		if diff > stalenessWindow {
			return ValidationResult{
				Valid:  false,
				Reason: ReasonStaleTimestamp,
				Detail: fmt.Sprintf(
					"timestamp %s behind server time (threshold %s)",
					diff.Truncate(time.Second),
					stalenessWindow,
				),
			}
		}
	}

	return ValidationResult{Valid: true}
}
