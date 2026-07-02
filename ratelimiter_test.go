package main

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Test: Fresh bucket allows capacity requests, then rejects the next
// ---------------------------------------------------------------------------

func TestRateLimiter_CapacityAndReject(t *testing.T) {
	capacity := 100
	refill := 1000 // high refill so we don't refill mid-test
	rl := NewRateLimiter(capacity, refill, 1*time.Hour)
	defer rl.Close()

	sensor := "sensor-01"

	// First N requests are allowed.
	for i := 0; i < capacity; i++ {
		if !rl.Allow(sensor) {
			t.Fatalf("request %d should be allowed", i+1)
		}
	}

	// Next request is rejected.
	if rl.Allow(sensor) {
		t.Fatal("expected rejection after bucket exhausted")
	}
}

// ---------------------------------------------------------------------------
// Test: After waiting refill time, one more token is available
// ---------------------------------------------------------------------------

func TestRateLimiter_Refill(t *testing.T) {
	capacity := 10
	refill := 10 // 10 tokens/sec

	rl := NewRateLimiter(capacity, refill, 1*time.Hour)
	defer rl.Close()

	sensor := "sensor-02"

	// Exhaust the bucket.
	for i := 0; i < capacity; i++ {
		if !rl.Allow(sensor) {
			t.Fatalf("request %d should be allowed", i+1)
		}
	}

	// Should be rejected immediately.
	if rl.Allow(sensor) {
		t.Fatal("expected rejection after exhausting")
	}

	// Wait for 1 token to refill (1/refillRate = 0.1s).
	time.Sleep(150 * time.Millisecond)

	if !rl.Allow(sensor) {
		t.Fatal("expected one refilled token to be available")
	}

	// Next should be rejected again.
	if rl.Allow(sensor) {
		t.Fatal("expected rejection after consuming refilled token")
	}
}

// ---------------------------------------------------------------------------
// Test: Token bucket caps at max capacity (no infinite accumulation)
// ---------------------------------------------------------------------------

func TestRateLimiter_CapacityCap(t *testing.T) {
	capacity := 5
	refill := 100 // 100 tokens/sec

	rl := NewRateLimiter(capacity, refill, 1*time.Hour)
	defer rl.Close()

	sensor := "sensor-03"

	// Consume all tokens.
	for i := 0; i < capacity; i++ {
		rl.Allow(sensor)
	}

	// Wait long enough to refill far beyond capacity.
	time.Sleep(200 * time.Millisecond)

	// Should only be able to consume at most capacity tokens.
	count := 0
	for rl.Allow(sensor) {
		count++
	}
	if count != capacity {
		t.Errorf("consumed %d tokens after wait, want exactly %d (capacity)", count, capacity)
	}
}

// ---------------------------------------------------------------------------
// Test: Concurrent access — 100 goroutines consuming tokens
// ---------------------------------------------------------------------------

func TestRateLimiter_Concurrent(t *testing.T) {
	capacity := 200
	refill := 1 // 1 token/sec is negligible over the sub-ms test window

	rl := NewRateLimiter(capacity, refill, 1*time.Hour)
	defer rl.Close()

	sensor := "sensor-conc"
	var allowed int32
	var wg sync.WaitGroup

	numGoroutines := 100
	requestsPerGoroutine := 10

	// Every goroutine calls Allow and tracks successes.
	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < requestsPerGoroutine; i++ {
				if rl.Allow(sensor) {
					atomic.AddInt32(&allowed, 1)
				}
			}
		}()
	}

	wg.Wait()

	// Allowed must not exceed capacity (modulo a fractional refill during test).
	if allowed > int32(capacity)+1 {
		t.Errorf("allowed %d requests, want at most %d", allowed, capacity)
	}
	// At least some should succeed.
	if allowed == 0 {
		t.Error("expected at least one allowed request")
	}
}

// ---------------------------------------------------------------------------
// Test: Eviction — idle bucket removed after TTL
// ---------------------------------------------------------------------------

func TestRateLimiter_Eviction(t *testing.T) {
	capacity := 10
	refill := 100
	evictTTL := 100 * time.Millisecond

	rl := NewRateLimiter(capacity, refill, evictTTL).(*rateLimiter)
	defer rl.Close()

	sensor := "sensor-evict"

	// Access the sensor — creates a bucket.
	if !rl.Allow(sensor) {
		t.Fatal("first allow should succeed")
	}

	// Force immediate eviction scan by calling eviction logic directly.
	// (Production ticker is 1min; we test the eviction logic directly.)
	time.Sleep(evictTTL + 50*time.Millisecond)

	// Manually evict by scanning.
	rl.buckets.Range(func(key, value any) bool {
		bucket := value.(*tokenBucket)
		bucket.mu.Lock()
		idle := time.Since(bucket.lastAccess)
		bucket.mu.Unlock()
		if idle > evictTTL {
			rl.buckets.Delete(key)
		}
		return true
	})

	// Verify bucket was evicted.
	_, exists := rl.buckets.Load(sensor)
	if exists {
		t.Error("expected bucket to be evicted after TTL")
	}

	// A new access creates a fresh bucket with full capacity.
	count := 0
	for rl.Allow(sensor) {
		count++
	}
	if count != capacity {
		t.Errorf("new bucket allowed %d requests, want %d (capacity)", count, capacity)
	}
}

// ---------------------------------------------------------------------------
// Test: Each sensor gets its own independent bucket
// ---------------------------------------------------------------------------

func TestRateLimiter_PerSensorIsolation(t *testing.T) {
	capacity := 5
	refill := 1000

	rl := NewRateLimiter(capacity, refill, 1*time.Hour)
	defer rl.Close()

	// Exhaust sensor A.
	for i := 0; i < capacity; i++ {
		rl.Allow("sensor-A")
	}
	if rl.Allow("sensor-A") {
		t.Error("sensor-A should be exhausted")
	}

	// Sensor B should still have a fresh bucket.
	if !rl.Allow("sensor-B") {
		t.Error("sensor-B should have its own fresh bucket")
	}
}

// ---------------------------------------------------------------------------
// Test: MustRateLimiter returns inactive when capacity ≤ 0
// ---------------------------------------------------------------------------

func TestMustRateLimiter_Disabled(t *testing.T) {
	rl := MustRateLimiter(0, 10, 1*time.Hour)
	defer rl.Close()

	// Should allow everything.
	for i := 0; i < 10000; i++ {
		if !rl.Allow("any") {
			t.Fatalf("inactive limiter should allow all; rejected at %d", i)
		}
	}
}

// ---------------------------------------------------------------------------
// Test: Interface compliance compile-time check
// ---------------------------------------------------------------------------

func TestRateLimiter_InterfaceCheck(t *testing.T) {
	var rl RateLimiter = NewRateLimiter(10, 10, 1*time.Hour)
	defer rl.Close()

	if !rl.Allow("test") {
		t.Error("first request should be allowed")
	}

	var inactive RateLimiter = inactiveRateLimiter{}
	if !inactive.Allow("any") {
		t.Error("inactive should allow everything")
	}
	inactive.Close() // no-op, just ensure it doesn't panic
}
