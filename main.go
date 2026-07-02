package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	cfg, err := LoadConfig()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	// --- Metrics ---
	metrics := NewMetrics()

	// --- Rate limiter ---
	rl := MustRateLimiter(cfg.RateLimitCapacity, cfg.RateLimitRefillSec, cfg.RateLimitEvictTTL)
	defer rl.Close()

	// --- Database ---
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	dbw, err := NewDBWriter(ctx, cfg.DBURL, cfg.DBMaxConns)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer dbw.Close()

	// --- Buffer ---
	buf := NewWriteBuffer(
		cfg.BufferMaxSize,
		cfg.BufferFlushInterval,
		func(readings []Reading) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := dbw.WriteBatch(ctx, readings)
			if err != nil {
				metrics.BufferFlushErrors.Inc()
				return err
			}
			metrics.BufferFlushesTotal.WithLabelValues("size").Inc()
			return nil
		},
		cfg.BufferMaxRetries,
	)
	defer buf.Close()

	// --- Handler ---
	handler := NewHandler(cfg, rl, buf, metrics)

	// --- HTTP server ---
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	mux.Handle("GET /metrics", MetricsHandler())

	srv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: withMetrics(mux, metrics),
	}

	// Start server in background.
	go func() {
		log.Printf("listening on %s", cfg.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve: %v", err)
		}
	}()

	// --- Graceful shutdown ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit
	log.Printf("received signal %v, shutting down", sig)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}

	buf.Close()
	dbw.Close()
	log.Println("shutdown complete")
}

// withMetrics wraps a handler with Prometheus HTTP metrics.
func withMetrics(next http.Handler, m *Metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := prometheus.NewTimer(m.RequestDuration.WithLabelValues(r.Method, r.URL.Path))
		defer timer.ObserveDuration()

		wrapped := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(wrapped, r)

		code := strconv.Itoa(wrapped.statusCode)
		m.RequestsTotal.WithLabelValues(r.Method, r.URL.Path, code).Inc()
	})
}

// statusRecorder captures the HTTP status code written to the response.
type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.statusCode = code
	sr.ResponseWriter.WriteHeader(code)
}
