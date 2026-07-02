package main

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// LoadConfig reads environment variables and overlays them on top of defaults.
// Unknown or unset variables keep their default values.
func LoadConfig() (Config, error) {
	c := DefaultConfig()

	if v := os.Getenv("LISTEN_ADDR"); v != "" {
		c.ListenAddr = v
	}
	if v := os.Getenv("METRICS_ADDR"); v != "" {
		c.MetricsAddr = v
	}
	if v := os.Getenv("DB_URL"); v != "" {
		c.DBURL = v
	}

	var err error
	c.DBMaxConns, err = getEnvInt("DB_MAX_CONNS", c.DBMaxConns)
	if err != nil {
		return c, fmt.Errorf("DB_MAX_CONNS: %w", err)
	}
	c.MaxBatchSize, err = getEnvInt("MAX_BATCH_SIZE", c.MaxBatchSize)
	if err != nil {
		return c, fmt.Errorf("MAX_BATCH_SIZE: %w", err)
	}
	c.MaxBodyBytes, err = getEnvInt64("MAX_BODY_BYTES", c.MaxBodyBytes)
	if err != nil {
		return c, fmt.Errorf("MAX_BODY_BYTES: %w", err)
	}
	c.RateLimitCapacity, err = getEnvInt("RATE_LIMIT_CAPACITY", c.RateLimitCapacity)
	if err != nil {
		return c, fmt.Errorf("RATE_LIMIT_CAPACITY: %w", err)
	}
	c.RateLimitRefillSec, err = getEnvInt("RATE_LIMIT_REFILL_PER_SEC", c.RateLimitRefillSec)
	if err != nil {
		return c, fmt.Errorf("RATE_LIMIT_REFILL_PER_SEC: %w", err)
	}
	c.BufferMaxSize, err = getEnvInt("BUFFER_MAX_SIZE", c.BufferMaxSize)
	if err != nil {
		return c, fmt.Errorf("BUFFER_MAX_SIZE: %w", err)
	}
	c.BufferMaxRetries, err = getEnvInt("BUFFER_MAX_RETRIES", c.BufferMaxRetries)
	if err != nil {
		return c, fmt.Errorf("BUFFER_MAX_RETRIES: %w", err)
	}

	c.RateLimitEvictTTL, err = getEnvDuration("RATE_LIMIT_EVICT_TTL", c.RateLimitEvictTTL)
	if err != nil {
		return c, fmt.Errorf("RATE_LIMIT_EVICT_TTL: %w", err)
	}
	c.StalenessWindow, err = getEnvDuration("STALENESS_WINDOW", c.StalenessWindow)
	if err != nil {
		return c, fmt.Errorf("STALENESS_WINDOW: %w", err)
	}
	c.FutureTolerance, err = getEnvDuration("FUTURE_TOLERANCE", c.FutureTolerance)
	if err != nil {
		return c, fmt.Errorf("FUTURE_TOLERANCE: %w", err)
	}
	c.BufferFlushInterval, err = getEnvDuration("BUFFER_FLUSH_INTERVAL", c.BufferFlushInterval)
	if err != nil {
		return c, fmt.Errorf("BUFFER_FLUSH_INTERVAL: %w", err)
	}
	c.ShutdownTimeout, err = getEnvDuration("SHUTDOWN_TIMEOUT", c.ShutdownTimeout)
	if err != nil {
		return c, fmt.Errorf("SHUTDOWN_TIMEOUT: %w", err)
	}

	return c, nil
}

func getEnvInt(key string, defaultVal int) (int, error) {
	s := os.Getenv(key)
	if s == "" {
		return defaultVal, nil
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid integer: %q", s)
	}
	return v, nil
}

func getEnvInt64(key string, defaultVal int64) (int64, error) {
	s := os.Getenv(key)
	if s == "" {
		return defaultVal, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid integer: %q", s)
	}
	return v, nil
}

func getEnvDuration(key string, defaultVal time.Duration) (time.Duration, error) {
	s := os.Getenv(key)
	if s == "" {
		return defaultVal, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration: %q (use format like 30m, 5s, 1h)", s)
	}
	return d, nil
}
