# enviro-ingest — Design Document

## 1. Overview

**enviro-ingest** is a high-throughput sensor data ingestion gateway written in Go. It accepts batches of environmental sensor readings over HTTP, validates data quality, rate-limits per sensor, buffers writes in memory, and flushes to TimescaleDB. The project exposes Prometheus metrics for operational observability.

This is the kind of system someone who built IoT data pipelines at an environmental monitoring company would extract into a standalone, reusable service — distilling the core ingestion path from a larger platform into a focused, well-tested component.

### Goals

- Accept batches of readings from heterogeneous sensor fleets over HTTP with minimal latency.
- Enforce per-sensor rate limits to protect downstream storage from misbehaving devices.
- Reject bad data at the edge: out-of-range values, anomalous spikes, and stale timestamps.
- Buffer validated writes and flush to TimescaleDB in efficient batches.
- Expose Prometheus-compatible metrics for every stage of the pipeline.

### Non-Goals

- Authentication/authorization (assumes an upstream API gateway or mTLS termination).
- Sensor provisioning, firmware management, or device lifecycle.
- Complex analytics, alerting rules, or downstream event processing.
- Multi-region replication or cross-cluster coordination.

---

## 2. Architecture

```
                    ┌──────────────────────────────────────────────────┐
                    │                  enviro-ingest                   │
                    │                                                  │
  HTTP POST         │  ┌────────────┐  ┌────────────┐  ┌────────────┐  │   Batch INSERT
  /v1/ingest  ────▶ │  │ Rate       │─▶│ Validator  │─▶│ Write      │──│──▶ TimescaleDB
  (JSON batch)      │  │ Limiter    │  │            │  │ Buffer     │  │
                    │  │ (per-sensor│  │ range      │  │ (in-memory │  │
                    │  │  token     │  │ spike      │  │  flush on  │  │
                    │  │  bucket)   │  │ staleness  │  │  size|time)│  │
                    │  └────────────┘  └────────────┘  └────────────┘  │
                    │                                                  │
  GET /metrics ◀────│───── Prometheus counters/histograms/gauges ──────│
                    └──────────────────────────────────────────────────┘
```

### Request Flow

1. Client POSTs a JSON batch of sensor readings to `/v1/ingest`.
2. The handler deserializes and iterates over readings.
3. **Rate Limiter** — Each reading's `sensor_id` is checked against a per-sensor token bucket. If the bucket is empty, the reading is rejected (counted, not errored — the batch continues).
4. **Validator** — Each reading passes through range checks, spike detection, and staleness checks for its declared metric type. Failures are tallied per-reason and excluded from the write path.
5. **Write Buffer** — Validated readings are appended to an in-memory buffer. When the buffer reaches a configurable size threshold *or* a configurable time interval elapses (whichever comes first), the buffer is flushed.
6. **TimescaleDB Flush** — The flush operation executes a batched `INSERT` (via `pgx.CopyFrom`) into a TimescaleDB hypertable. On failure, readings are re-enqueued for the next cycle (with a retry cap).
7. The HTTP response returns a per-reading receipt indicating `accepted`, `rate_limited`, or `validation_failed` with a reason code.

---

## 3. Data Model

### 3.1 Sensor Reading (Wire Format)

```jsonc
// POST /v1/ingest
{
  "readings": [
    {
      "sensor_id":  "sensor-0042",
      "metric":     "pm25",
      "value":      35.2,
      "timestamp":  "2024-06-15T14:30:00Z",  // RFC 3339
      "tags": {                                // optional; pass-through metadata
        "site": "fremont-west",
        "unit": "ug/m3"
      }
    }
    // ... up to N readings per batch
  ]
}
```

### 3.2 Supported Metrics

The system validates 10 environmental metrics. Each has a valid range and a spike threshold (maximum percentage change from the sensor's last-known value before flagging).

| Metric Key   | Description                | Unit   | Valid Min | Valid Max | Spike Threshold |
|-------------|----------------------------|--------|-----------|-----------|-----------------|
| `pm25`      | Fine particulate matter     | μg/m³  | 0.0       | 1000.0    | 300%            |
| `pm10`      | Coarse particulate matter   | μg/m³  | 0.0       | 2000.0    | 300%            |
| `co`        | Carbon monoxide             | ppm    | 0.0       | 500.0     | 200%            |
| `no2`       | Nitrogen dioxide            | ppb    | 0.0       | 2000.0    | 250%            |
| `so2`       | Sulfur dioxide              | ppb    | 0.0       | 1500.0    | 250%            |
| `o3`        | Ozone                       | ppb    | 0.0       | 600.0     | 200%            |
| `temp`      | Temperature                 | °C     | -60.0     | 60.0      | 50%*            |
| `humidity`  | Relative humidity           | %      | 0.0       | 100.0     | 100%            |
| `do`        | Dissolved oxygen            | mg/L   | 0.0       | 20.0      | 150%            |
| `ph`        | pH level                    | —      | 0.0       | 14.0      | 50%*            |

\* Temperature and pH spike thresholds use absolute delta (5°C, 2.0 pH units) rather than percentage, since small base values make percentage change misleading.

### 3.3 TimescaleDB Schema

```sql
CREATE TABLE IF NOT EXISTS sensor_readings (
    time        TIMESTAMPTZ     NOT NULL,
    sensor_id   TEXT            NOT NULL,
    metric      TEXT            NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    tags        JSONB
);

-- Convert to hypertable (7-day chunks)
SELECT create_hypertable('sensor_readings', 'time',
    chunk_time_interval => INTERVAL '7 days'
);

-- Index for per-sensor queries
CREATE INDEX idx_sensor_metric_time
    ON sensor_readings (sensor_id, metric, time DESC);

-- Compression policy (compress chunks older than 30 days)
ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'sensor_id, metric',
    timescaledb.compress_orderby = 'time DESC'
);
SELECT add_compression_policy('sensor_readings', INTERVAL '30 days');
```

---

## 4. Component Design

### 4.1 HTTP Handler

**Router:** `net/http` with a lightweight mux (`chi` or hand-rolled). Only two routes:

| Method | Path          | Description                      |
|--------|---------------|----------------------------------|
| POST   | `/v1/ingest`  | Batch sensor reading ingestion   |
| GET    | `/metrics`    | Prometheus metrics endpoint      |
| GET    | `/healthz`    | Liveness probe (returns 200)     |

**Batch size limit:** Configurable max readings per request (default: 1000). Requests exceeding this return `400 Bad Request` without processing. Request body size is capped at 5 MB via `http.MaxBytesReader`.

**Response format:**

```jsonc
// 200 OK (partial failures are not HTTP errors)
{
  "accepted":  847,
  "rejected":  53,
  "errors": [
    { "index": 3,  "sensor_id": "sensor-0042", "reason": "rate_limited" },
    { "index": 17, "sensor_id": "sensor-0099", "reason": "spike_detected",
      "detail": "pm25: 450.0 vs last 35.2 (1178% change, threshold 300%)" },
    { "index": 22, "sensor_id": "sensor-0101", "reason": "stale_timestamp",
      "detail": "timestamp 47m behind server time (threshold 30m)" }
    // ... truncated; full list in response
  ]
}
```

The handler always returns `200` for well-formed requests. Per-reading failures are reported in the `errors` array — this prevents clients from retrying entire batches when only a subset of readings have quality issues.

### 4.2 Rate Limiter

**Algorithm:** Token bucket, implemented per sensor.

```go
type TokenBucket struct {
    tokens     float64
    maxTokens  float64
    refillRate float64   // tokens per second
    lastRefill time.Time
    mu         sync.Mutex
}
```

**Storage:** `sync.Map` keyed by `sensor_id` → `*TokenBucket`. Buckets are created lazily on first sight of a sensor. A background goroutine evicts buckets that haven't been touched in a configurable TTL (default: 1 hour) to prevent unbounded memory growth.

**Defaults:**
- Bucket capacity: 100 tokens
- Refill rate: 10 tokens/second
- Each reading consumes 1 token

**Why token bucket:** It allows short bursts (a sensor dumping a backlog) while enforcing a sustained rate ceiling. This matches IoT traffic patterns better than a fixed-window counter, which penalizes bursty-but-compliant devices.

### 4.3 Validator

The validator is a pure function with signature:

```go
type ValidationResult struct {
    Valid  bool
    Reason string  // empty if valid
    Detail string  // human-readable context
}

func Validate(reading Reading, lastKnown *Reading) ValidationResult
```

It runs three checks in order, short-circuiting on first failure:

**1. Range Check**
Look up the metric's `[min, max]` bounds from the metric registry. If `value < min` or `value > max`, reject with `out_of_range`.

**2. Spike Detection**
If a `lastKnown` reading exists for this sensor+metric pair:
- For percentage-based metrics: compute `|value - last| / |last| * 100`. If it exceeds the metric's spike threshold, reject with `spike_detected`.
- For absolute-delta metrics (temp, pH): compute `|value - last|`. If it exceeds the absolute threshold, reject.
- Edge case: if `lastKnown.value == 0`, skip spike detection (avoid division by zero; the range check already ensures sanity).

**3. Staleness Check**
Compare `reading.timestamp` against server time. If the reading is older than a configurable staleness window (default: 30 minutes), reject with `stale_timestamp`. Also reject future timestamps beyond a small jitter tolerance (default: 1 minute) with `future_timestamp`.

**Last-known state:** Maintained in a `sync.Map` of `sensor_id:metric` → `Reading`. Updated only when a reading passes validation. This is ephemeral in-memory state — on restart, the first reading per sensor+metric always passes spike detection, which is the correct behavior (no baseline → no spike to detect).

### 4.4 Write Buffer

```go
type WriteBuffer struct {
    mu            sync.Mutex
    buf           []Reading
    maxSize       int           // flush when len(buf) >= maxSize
    flushInterval time.Duration // flush on timer tick
    flushFn       func([]Reading) error
}
```

**Flush strategy:** Whichever trigger fires first:
- **Size-based:** Buffer reaches `maxSize` (default: 500 readings). The goroutine appending a reading that hits the threshold triggers a synchronous flush.
- **Time-based:** A background ticker fires every `flushInterval` (default: 5 seconds). If the buffer is non-empty, it flushes.

**Flush mechanics:**
1. Lock the mutex.
2. Swap `buf` with a fresh slice (the old slice becomes the flush payload).
3. Unlock immediately — new writes go into the fresh buffer while the flush proceeds.
4. Call `flushFn` with the payload.
5. On failure: log the error, increment `flush_errors_total`, and re-enqueue the payload (prepend to the new buffer). A `maxRetries` counter per payload prevents infinite re-enqueue (default: 3 retries, then drop with metric increment).

**Shutdown:** `WriteBuffer` exposes a `Close()` method that stops the ticker and performs a final flush of any remaining readings. This is wired into the server's graceful shutdown via `signal.NotifyContext`.

### 4.5 TimescaleDB Writer

**Connection:** `pgx` connection pool (`pgxpool.Pool`) with configurable `max_conns` (default: 5), `min_conns` (1), and `max_conn_lifetime` (30 minutes).

**Batch insert:** Uses `pgx.CopyFrom` with the `pgx.CopyFromRows` adapter, which maps to PostgreSQL's `COPY` protocol — the fastest path for bulk inserts. Each flush becomes a single `COPY` operation.

```go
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
```

### 4.6 Prometheus Metrics

All metrics are prefixed with `enviro_ingest_`.

| Metric Name                              | Type      | Labels                    | Description                                    |
|------------------------------------------|-----------|---------------------------|------------------------------------------------|
| `http_requests_total`                    | Counter   | `method`, `path`, `code`  | Total HTTP requests                            |
| `http_request_duration_seconds`          | Histogram | `method`, `path`          | Request latency distribution                   |
| `readings_received_total`                | Counter   | —                         | Total individual readings received             |
| `readings_accepted_total`                | Counter   | `metric`                  | Readings that passed validation                |
| `readings_rejected_total`                | Counter   | `reason`                  | Readings rejected (rate_limited, out_of_range, spike_detected, stale_timestamp, future_timestamp) |
| `rate_limiter_buckets_active`            | Gauge     | —                         | Current number of tracked sensor buckets       |
| `buffer_size`                            | Gauge     | —                         | Current readings in the write buffer           |
| `buffer_flushes_total`                   | Counter   | `trigger`                 | Flushes by trigger type (size, timer)          |
| `buffer_flush_duration_seconds`          | Histogram | —                         | Time spent flushing to DB                      |
| `buffer_flush_errors_total`              | Counter   | —                         | Failed flush attempts                          |
| `buffer_dropped_total`                   | Counter   | —                         | Readings dropped after max retries             |

---

## 5. Configuration

All configuration is via environment variables (12-factor style), with sane defaults for local development.

| Variable                          | Default           | Description                                          |
|-----------------------------------|-------------------|------------------------------------------------------|
| `LISTEN_ADDR`                     | `:8080`           | HTTP server bind address                             |
| `METRICS_ADDR`                    | `:9090`           | Prometheus metrics endpoint bind address             |
| `DB_URL`                          | *(required)*      | TimescaleDB connection string (PostgreSQL DSN)       |
| `DB_MAX_CONNS`                    | `5`               | Connection pool max connections                      |
| `MAX_BATCH_SIZE`                  | `1000`            | Maximum readings per HTTP request                    |
| `MAX_BODY_BYTES`                  | `5242880`         | Max request body size (5 MB)                         |
| `RATE_LIMIT_CAPACITY`             | `100`             | Token bucket capacity per sensor                     |
| `RATE_LIMIT_REFILL_PER_SEC`       | `10`              | Token bucket refill rate per sensor                  |
| `RATE_LIMIT_EVICT_TTL`            | `1h`              | Idle time before evicting a sensor's bucket          |
| `STALENESS_WINDOW`                | `30m`             | Max age of a reading's timestamp                     |
| `FUTURE_TOLERANCE`                | `1m`              | Max future drift allowed for a reading's timestamp   |
| `BUFFER_MAX_SIZE`                 | `500`             | Flush buffer when this many readings accumulate      |
| `BUFFER_FLUSH_INTERVAL`           | `5s`              | Flush buffer on this interval regardless of size     |
| `BUFFER_MAX_RETRIES`              | `3`               | Max re-enqueue attempts for failed flushes           |
| `SHUTDOWN_TIMEOUT`                | `15s`             | Graceful shutdown deadline                           |

---

## 6. Project Structure

```
enviro-ingest/
├── main.go                  # Entry point: config loading, wiring, server startup/shutdown
├── config.go                # Env-var parsing into a typed Config struct
├── handler.go               # HTTP handler for /v1/ingest
├── handler_test.go          # HTTP handler tests (httptest)
├── ratelimiter.go           # Token bucket rate limiter (per-sensor)
├── ratelimiter_test.go      # Rate limiter unit tests
├── validator.go             # Data quality validation (range, spike, staleness)
├── validator_test.go        # Validator unit tests (table-driven)
├── buffer.go                # In-memory write buffer with flush logic
├── buffer_test.go           # Buffer tests (size trigger, timer trigger, retry, shutdown flush)
├── writer.go                # TimescaleDB batch writer (pgx CopyFrom)
├── metrics.go               # Prometheus metric definitions and registration
├── models.go                # Reading, ValidationResult, Response structs
├── schema.sql               # TimescaleDB table + hypertable + index DDL
├── go.mod
├── go.sum
├── Dockerfile               # Multi-stage build (build → scratch/distroless)
├── docker-compose.yml       # Local dev: enviro-ingest + TimescaleDB + Prometheus
└── README.md
```

**Target line count:** ~450 lines of production Go code across `main.go`, `config.go`, `handler.go`, `ratelimiter.go`, `validator.go`, `buffer.go`, `writer.go`, `metrics.go`, and `models.go`. Tests are separate and uncapped.

---

## 7. Testing Strategy

### 7.1 Validator Tests (`validator_test.go`)

Table-driven tests covering all 10 metrics. Each metric needs cases for:
- Happy path (value within range, no spike, fresh timestamp)
- Below-min and above-max range violations
- Spike detection with a realistic last-known value
- Spike detection skipped when no last-known exists
- Edge case: `lastKnown.value == 0` — spike detection bypassed
- Staleness: timestamp 31 minutes old → rejected
- Staleness: timestamp 29 minutes old → accepted
- Future timestamp: 2 minutes ahead → rejected
- Future timestamp: 30 seconds ahead → accepted (within jitter)

For temp/pH, dedicated cases for the absolute-delta spike logic.

### 7.2 Rate Limiter Tests (`ratelimiter_test.go`)

- Fresh bucket allows `capacity` requests, then rejects the next.
- After waiting `1/refillRate` seconds, one more token is available.
- Concurrent access: spawn 100 goroutines consuming tokens simultaneously, assert total allowed ≤ capacity (tests mutex correctness).
- Eviction: set a short TTL, consume a token, wait past TTL, confirm bucket is evicted and a new one is created on next access.

### 7.3 Buffer Tests (`buffer_test.go`)

- **Size-triggered flush:** Push `maxSize` readings, assert `flushFn` was called with the full batch.
- **Timer-triggered flush:** Push 1 reading, wait for `flushInterval` + margin, assert flush.
- **Swap isolation:** During flush, new writes go to a fresh buffer (not the one being flushed). Confirm by injecting a slow `flushFn` and writing during it.
- **Retry on failure:** `flushFn` returns error on first call, succeeds on second. Assert readings are re-enqueued and eventually flushed.
- **Drop after max retries:** `flushFn` fails 4 times, assert readings are dropped and `buffer_dropped_total` increments.
- **Graceful shutdown:** Call `Close()`, assert final flush happens with whatever is in the buffer.

### 7.4 Handler Tests (`handler_test.go`)

Uses `httptest.NewServer` with mock implementations of the rate limiter, validator, and buffer (interface-based injection).

- Valid batch → 200, all accepted.
- Batch with mixed valid/invalid → 200, partial acceptance, errors array populated.
- Oversized batch (> `MAX_BATCH_SIZE`) → 400.
- Malformed JSON → 400.
- Empty readings array → 200 with 0 accepted (not an error).
- Body exceeding `MAX_BODY_BYTES` → 413.

---

## 8. Key Design Decisions

### Why return 200 on partial failure?

IoT clients are often constrained devices running simple retry logic. If the server returns 4xx for a batch where 95% of readings are fine, many clients will retry the entire batch — creating a storm of duplicate writes. Returning 200 with a per-reading receipt lets smart clients act on individual failures and dumb clients avoid unnecessary retries.

### Why in-memory buffer instead of write-through?

Individual `INSERT` per reading at 500K readings/hour would saturate the database connection pool with small transactions. Batching into `COPY` operations amortizes connection overhead, reduces WAL pressure, and aligns with how TimescaleDB's chunk management works most efficiently. The trade-off is potential data loss on crash (up to one buffer's worth of readings). For environmental monitoring at this scale, that's acceptable — the sensors will re-send, or the gap is tolerable.

### Why token bucket per sensor (not global)?

A global rate limit punishes well-behaved sensors when a single malfunctioning device floods the endpoint. Per-sensor bucketing isolates blast radius: one runaway sensor gets throttled while the rest of the fleet continues normally. The memory overhead is modest (one small struct per active sensor, evicted after idle TTL).

### Why spike detection with absolute delta for temp/pH?

A temperature reading going from 2°C to 5°C is a 150% increase but a perfectly plausible 3°C change over a reporting interval. Percentage-based spike detection produces false positives near zero. Absolute thresholds (5°C for temperature, 2.0 units for pH) match the physical reality of how these quantities change.

---

## 9. Observability & Operations

### Prometheus + Grafana Dashboard

The recommended dashboard has four rows:

1. **Ingest Traffic** — `readings_received_total` rate, `readings_accepted_total` rate, rejection rate by reason (stacked area).
2. **Rate Limiting** — `readings_rejected_total{reason="rate_limited"}` rate, `rate_limiter_buckets_active` gauge.
3. **Buffer Health** — `buffer_size` gauge, `buffer_flushes_total` rate by trigger, `buffer_flush_duration_seconds` p50/p99.
4. **Errors** — `buffer_flush_errors_total` rate, `buffer_dropped_total` rate, HTTP 4xx/5xx rates.

### Alerting Recommendations

| Alert                       | Condition                                         | Severity |
|-----------------------------|---------------------------------------------------|----------|
| High rejection rate         | `rejected / received > 0.2` for 5m                | Warning  |
| Flush errors sustained      | `flush_errors_total` increasing for 3m            | Critical |
| Buffer growing unbounded    | `buffer_size > 5 * BUFFER_MAX_SIZE` for 2m        | Critical |
| Readings dropped            | `buffer_dropped_total` increase > 0               | Critical |

### Graceful Shutdown

On `SIGTERM`/`SIGINT`:
1. Stop accepting new HTTP connections.
2. Drain in-flight requests (up to `SHUTDOWN_TIMEOUT`).
3. Call `buffer.Close()` to flush remaining readings.
4. Close the database connection pool.

---

## 10. Local Development

```yaml
# docker-compose.yml
services:
  timescaledb:
    image: timescale/timescaledb:latest-pg16
    ports: ["5432:5432"]
    environment:
      POSTGRES_PASSWORD: devpassword
      POSTGRES_DB: enviro
    volumes:
      - ./schema.sql:/docker-entrypoint-initdb.d/001-schema.sql

  prometheus:
    image: prom/prometheus:latest
    ports: ["9191:9090"]
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml

  enviro-ingest:
    build: .
    ports: ["8080:8080", "9090:9090"]
    environment:
      DB_URL: postgres://postgres:devpassword@timescaledb:5432/enviro?sslmode=disable
    depends_on: [timescaledb]
```

```bash
# Quick smoke test
curl -s -X POST http://localhost:8080/v1/ingest \
  -H 'Content-Type: application/json' \
  -d '{
    "readings": [
      {"sensor_id":"test-001","metric":"pm25","value":42.5,"timestamp":"2024-06-15T14:30:00Z"},
      {"sensor_id":"test-001","metric":"temp","value":22.3,"timestamp":"2024-06-15T14:30:00Z"},
      {"sensor_id":"test-002","metric":"ph","value":7.1,"timestamp":"2024-06-15T14:30:00Z"}
    ]
  }' | jq .
```

---

## 11. Implementation Plan

The build order follows dependency edges — each phase produces a testable, compilable unit.

| Phase | Files                           | Description                                              | Est. Lines |
|-------|---------------------------------|----------------------------------------------------------|------------|
| 1     | `models.go`                     | Core types: `Reading`, `ValidationResult`, `Response`, metric registry (map of metric key → bounds/thresholds) | ~50 |
| 2     | `validator.go`, `validator_test.go` | Pure validation logic + comprehensive table-driven tests | ~80 + tests |
| 3     | `ratelimiter.go`, `ratelimiter_test.go` | Token bucket with eviction + concurrency tests   | ~80 + tests |
| 4     | `buffer.go`, `buffer_test.go`   | Write buffer with size/timer flush + retry + shutdown    | ~90 + tests |
| 5     | `writer.go`                     | `pgx.CopyFrom` batch writer                              | ~40 |
| 6     | `metrics.go`                    | Prometheus metric registration                           | ~35 |
| 7     | `config.go`                     | Env-var parsing with defaults                            | ~40 |
| 8     | `handler.go`, `handler_test.go` | HTTP handler wiring all components + integration tests   | ~50 + tests |
| 9     | `main.go`                       | Startup, signal handling, graceful shutdown              | ~40 |
| 10    | `schema.sql`, `Dockerfile`, `docker-compose.yml`, `README.md` | Infrastructure and documentation | — |

**Total production Go:** ~505 lines across 9 files (target ~450 after tightening during review).

---

## 12. README Outline

The README should cover:

1. **What it is** — one-paragraph description with the architecture diagram from §2.
2. **Quick start** — `docker compose up`, curl example from §10.
3. **Configuration** — table from §5.
4. **API Reference** — request/response format from §4.1.
5. **Supported Metrics** — table from §3.2.
6. **Data Quality Rules** — brief explanation of range/spike/staleness with examples.
7. **Monitoring** — link to example Grafana dashboard JSON, key metrics to watch.
8. **Testing** — `go test ./... -v -race` and what each test file covers.
9. **Design Decisions** — condensed version of §8, linking to this doc for detail.
10. **License** — MIT.
