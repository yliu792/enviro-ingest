package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DBWriter handles batch insertion of readings into TimescaleDB via COPY protocol.
type DBWriter struct {
	pool *pgxpool.Pool
}

// NewDBWriter creates a connection pool and verifies connectivity.
func NewDBWriter(ctx context.Context, dbURL string, maxConns int) (*DBWriter, error) {
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("parse db url: %w", err)
	}
	cfg.MaxConns = int32(maxConns)
	cfg.MinConns = 1
	cfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}

	return &DBWriter{pool: pool}, nil
}

// WriteBatch inserts a batch of readings using COPY for maximum throughput.
func (w *DBWriter) WriteBatch(ctx context.Context, readings []Reading) error {
	_, err := w.pool.CopyFrom(
		ctx,
		pgx.Identifier{"sensor_readings"},
		[]string{"time", "sensor_id", "metric", "value", "tags"},
		pgx.CopyFromSlice(len(readings), func(i int) ([]any, error) {
			r := readings[i]
			return []any{r.Timestamp, r.SensorID, r.Metric, r.Value, r.Tags}, nil
		}),
	)
	return err
}

// Close shuts down the connection pool.
func (w *DBWriter) Close() {
	w.pool.Close()
}
