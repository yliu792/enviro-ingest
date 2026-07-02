package main

import (
	"fmt"
	"sync"
	"time"
)

// RateLimiter is the interface for per-sensor token-bucket rate limiting.
// Mocked in handler tests.
type RateLimiter interface {
	Allow(sensorID string) bool
	Close()
}

// tokenBucket holds the state for a single sensor's token bucket.
type tokenBucket struct {
	tokens     float64
	maxTokens  float64
	refillRate float64 // tokens per second
	lastRefill time.Time
	lastAccess time.Time // for eviction tracking
	mu         sync.Mutex
}

// allow attempts to consume one token. Returns true if allowed.
func (tb *tokenBucket) allow(now time.Time) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.lastAccess = now

	// Refill tokens based on elapsed time.
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.tokens += elapsed * tb.refillRate
	if tb.tokens > tb.maxTokens {
		tb.tokens = tb.maxTokens
	}
	tb.lastRefill = now

	if tb.tokens >= 1.0 {
		tb.tokens -= 1.0
		return true
	}
	return false
}

// rateLimiter is the concrete implementation using sync.Map.
type rateLimiter struct {
	buckets    sync.Map      // sensorID → *tokenBucket
	capacity   float64       // max tokens per bucket
	refillRate float64       // tokens per second
	evictTTL   time.Duration // idle time before eviction
	done       chan struct{} // signals eviction goroutine to stop
	stopOnce   sync.Once
}

// NewRateLimiter creates a rate limiter and starts its background eviction goroutine.
func NewRateLimiter(capacity, refillPerSec int, evictTTL time.Duration) RateLimiter {
	rl := &rateLimiter{
		capacity:   float64(capacity),
		refillRate: float64(refillPerSec),
		evictTTL:   evictTTL,
		done:       make(chan struct{}),
	}
	go rl.evictLoop()
	return rl
}

// Allow checks whether the sensor has a token available.
// Buckets are created lazily on first sight of a sensor.
func (rl *rateLimiter) Allow(sensorID string) bool {
	now := time.Now()

	val, _ := rl.buckets.LoadOrStore(sensorID, &tokenBucket{
		tokens:     rl.capacity,
		maxTokens:  rl.capacity,
		refillRate: rl.refillRate,
		lastRefill: now,
		lastAccess: now,
	})
	bucket := val.(*tokenBucket)
	return bucket.allow(now)
}

// evictLoop periodically scans buckets and removes those idle longer than evictTTL.
func (rl *rateLimiter) evictLoop() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-rl.done:
			return
		case t := <-ticker.C:
			rl.buckets.Range(func(key, value any) bool {
				bucket := value.(*tokenBucket)
				bucket.mu.Lock()
				idle := t.Sub(bucket.lastAccess)
				bucket.mu.Unlock()

				if idle > rl.evictTTL {
					rl.buckets.Delete(key)
				}
				return true // continue iteration
			})
		}
	}
}

// Close stops the background eviction goroutine.
func (rl *rateLimiter) Close() {
	rl.stopOnce.Do(func() {
		close(rl.done)
	})
}

// Ensure rateLimiter implements RateLimiter.
var _ RateLimiter = (*rateLimiter)(nil)

// inactiveRateLimiter always allows every request. Used when rate limiting is disabled.
type inactiveRateLimiter struct{}

func (inactiveRateLimiter) Allow(string) bool { return true }
func (inactiveRateLimiter) Close()            {}

// MustRateLimiter validates the configuration and returns a RateLimiter.
// If capacity or refillPerSec are non-positive, returns an inactiveRateLimiter
// that allows everything through.
func MustRateLimiter(capacity, refillPerSec int, evictTTL time.Duration) RateLimiter {
	if capacity <= 0 || refillPerSec <= 0 {
		fmt.Println("WARNING: rate limiting disabled (capacity or refill rate <= 0)")
		return inactiveRateLimiter{}
	}
	return NewRateLimiter(capacity, refillPerSec, evictTTL)
}
