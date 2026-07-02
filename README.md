# enviro-ingest

High-throughput environmental sensor data ingestion gateway. Accepts batches of readings over HTTP, validates data quality, rate-limits per sensor, buffers writes in memory, and flushes to TimescaleDB. Exposes Prometheus metrics for observability.

## Quick start

```bash
docker compose up -d --build
```

Smoke test:

```bash
curl -s -X POST http://localhost:8080/v1/ingest \
  -H 'Content-Type: application/json' \
  -d '{
    "readings": [
      {"sensor_id":"sensor-01","metric":"pm25","value":42.5,"timestamp":"2026-06-17T03:40:00Z"},
      {"sensor_id":"sensor-01","metric":"temp","value":22.3,"timestamp":"2026-06-17T03:40:00Z"},
      {"sensor_id":"sensor-02","metric":"ph","value":7.1,"timestamp":"2026-06-17T03:40:00Z"}
    ]
  }' | python3 -m json.tool
```

Verify rows landed:

```bash
docker compose exec -T timescaledb psql -U postgres -d enviro \
  -c "SELECT time, sensor_id, metric, value FROM sensor_readings ORDER BY time DESC LIMIT 10;"
```

Check metrics:

```bash
curl -s http://localhost:8080/metrics | grep '^enviro_ingest'
```

## Architecture

```
Sensor Fleet → POST /v1/ingest → [Rate Limiter] → [Validator] → [Write Buffer] → TimescaleDB
                                      │                │              │
                                      ▼                ▼              ▼
                                 Prometheus Metrics (rate_limited, out_of_range, spike_detected, …)
```

- **Rate limiter:** Per-sensor token bucket (100 tokens, 10/sec refill). Buckets evicted after 1h idle.
- **Validator:** Pure-function, three checks in order: range, spike detection, staleness.
- **Write buffer:** In-memory buffer flushed on size (500) or timer (5s). Swap-flush with retry (3x) and graceful drain on shutdown.
- **TimescaleDB writer:** `pgx.CopyFrom` (PostgreSQL COPY protocol) for maximum insert throughput.

## API

### `POST /v1/ingest`

**Request:**

```json
{
  "readings": [
    {
      "sensor_id":  "sensor-0042",
      "metric":     "pm25",
      "value":      35.2,
      "timestamp":  "2024-06-15T14:30:00Z",
      "tags": {
        "site": "shenzhen-west",
        "unit": "ug/m3"
      }
    }
  ]
}
```

| Field | Type | Required | Notes |
|-------|------|----------|-------|
| `sensor_id` | string | yes | Opaque identifier from the sensor fleet |
| `metric` | string | yes | One of the 10 supported metrics (see below) |
| `value` | float64 | yes | Measurement value |
| `timestamp` | string | yes | RFC 3339; must be within staleness window |
| `tags` | object | no | Pass-through metadata stored as JSONB |

Limits: 1,000 readings per request, 5 MB body. These are configurable.

**Response (always 200 for well-formed requests):**

```json
{
  "accepted": 847,
  "rejected": 53,
  "errors": [
    {
      "index": 0,
      "sensor_id": "sensor-0042",
      "reason": "out_of_range",
      "detail": "pm25: value -1.0 outside [0.0, 1000.0]"
    },
    {
      "index": 3,
      "sensor_id": "sensor-0099",
      "reason": "spike_detected",
      "detail": "pm25: 500.0 vs last 10.0 (4900% change, threshold 300%)"
    },
    {
      "index": 7,
      "sensor_id": "sensor-0101",
      "reason": "stale_timestamp",
      "detail": "timestamp 47m0s behind server time (threshold 30m0s)"
    }
  ]
}
```

Error responses use standard HTTP status codes:

| Status | Condition |
|--------|-----------|
| 200 | Well-formed request (includes partial failures) |
| 400 | Malformed JSON or batch exceeds `MAX_BATCH_SIZE` |
| 413 | Body exceeds `MAX_BODY_BYTES` (default 5 MB) |

### `GET /healthz`

Returns `200 OK` with body `ok`. Used for Kubernetes liveness probes.

### `GET /metrics`

Prometheus metrics endpoint. All metrics are prefixed `enviro_ingest_`. See [Monitoring](#monitoring).

## Supported Metrics

| Key | Description | Unit | Min | Max | Spike Threshold |
|-----|-------------|------|-----|-----|-----------------|
| `pm25` | Fine particulate matter | µg/m³ | 0 | 1,000 | 300% |
| `pm10` | Coarse particulate matter | µg/m³ | 0 | 2,000 | 300% |
| `co` | Carbon monoxide | ppm | 0 | 500 | 200% |
| `no2` | Nitrogen dioxide | ppb | 0 | 2,000 | 250% |
| `so2` | Sulfur dioxide | ppb | 0 | 1,500 | 250% |
| `o3` | Ozone | ppb | 0 | 600 | 200% |
| `temp` | Temperature | °C | -60 | 60 | 5°C abs |
| `humidity` | Relative humidity | % | 0 | 100 | 100% |
| `do` | Dissolved oxygen | mg/L | 0 | 20 | 150% |
| `ph` | pH level | — | 0 | 14 | 2.0 abs |

Temperature and pH use absolute delta thresholds (5°C, 2.0 pH units) instead of percentage change, since small base values make percentages misleading.

## Data Quality Rules

Readings go through three validation checks, short-circuiting on first failure:

1. **Range check** — value must fall within `[min, max]`. Rejected with `out_of_range`.
2. **Spike detection** — if a previous reading exists for this sensor+metric pair and the last value is non-zero, the change must not exceed the spike threshold. Skipped on first sight of a sensor (no baseline). Rejected with `spike_detected`.
3. **Staleness** — timestamp must not be older than `STALENESS_WINDOW` (default 30m) or ahead of server time by more than `FUTURE_TOLERANCE` (default 1m). Rejected with `stale_timestamp` or `future_timestamp`.

## Configuration

All via environment variables (12-factor). See `DefaultConfig()` in `models.go` for defaults.

| Variable | Default | Description |
|----------|---------|-------------|
| `LISTEN_ADDR` | `:8080` | HTTP server bind address |
| `METRICS_ADDR` | `:9090` | Metrics bind address (currently served on same port) |
| `DB_URL` | *(required)* | PostgreSQL DSN for TimescaleDB |
| `DB_MAX_CONNS` | `5` | Connection pool max |
| `MAX_BATCH_SIZE` | `1000` | Max readings per request |
| `MAX_BODY_BYTES` | `5242880` | Max request body (5 MB) |
| `RATE_LIMIT_CAPACITY` | `100` | Token bucket capacity per sensor |
| `RATE_LIMIT_REFILL_PER_SEC` | `10` | Tokens refilled per second |
| `RATE_LIMIT_EVICT_TTL` | `1h` | Idle bucket eviction |
| `STALENESS_WINDOW` | `30m` | Max timestamp age |
| `FUTURE_TOLERANCE` | `1m` | Max future drift |
| `BUFFER_MAX_SIZE` | `500` | Flush buffer at this many readings |
| `BUFFER_FLUSH_INTERVAL` | `5s` | Flush buffer on this timer |
| `BUFFER_MAX_RETRIES` | `3` | Max flush retries before drop |
| `SHUTDOWN_TIMEOUT` | `15s` | Graceful shutdown deadline |

## Monitoring

All metrics are prefixed `enviro_ingest_`:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `http_requests_total` | Counter | method, path, code | HTTP request count |
| `http_request_duration_seconds` | Histogram | method, path | Request latency |
| `readings_received_total` | Counter | — | Total readings ingested |
| `readings_accepted_total` | Counter | metric | Accepted per metric |
| `readings_rejected_total` | Counter | reason | Rejected by reason |
| `rate_limiter_buckets_active` | Gauge | — | Active sensor buckets |
| `buffer_size` | Gauge | — | Readings in write buffer |
| `buffer_flushes_total` | Counter | trigger | Flushes (size, timer) |
| `buffer_flush_duration_seconds` | Histogram | — | Flush latency |
| `buffer_flush_errors_total` | Counter | — | Failed flushes |
| `buffer_dropped_total` | Counter | — | Dropped after max retries |

Prometheus is pre-configured in `docker-compose.yml` to scrape the service. Access it at `http://localhost:9191`.

### Key alerts to watch

- `rate(readings_rejected_total{reason="rate_limited"}[5m]) > 0` — sensors being throttled
- `rate(buffer_flush_errors_total[5m]) > 0` — database connectivity issues
- `buffer_dropped_total > 0` — data loss after max retries exhausted
- `rate(readings_rejected_total{reason="spike_detected"}[5m]) > 10` — possible sensor malfunction

## Testing

```bash
go test ./... -v -race
```

Test breakdown:

| File | Tests | Coverage |
|------|-------|----------|
| `validator_test.go` | 30+ table-driven | Range, spike (percent + absolute), staleness, future, short-circuit, all 10 metrics |
| `ratelimiter_test.go` | 8 | Capacity, refill, cap, 100-goroutine concurrency, eviction, per-sensor isolation |
| `buffer_test.go` | 9 | Size/timer flush, swap isolation, retry, drop, graceful shutdown, idempotent Close |
| `handler_test.go` | 8 | `httptest` with interface mocks: valid, mixed, rate-limited, oversized, malformed, empty, body-too-large, healthz |

Core logic coverage: 100% on validator, buffer, rate limiter core, handler pipeline, and models.

## Design Decisions

- **200 on partial failure** — avoids clients retrying entire batches when only a subset of readings are bad.
- **Token bucket per sensor** — allows bursts while enforcing sustained rate. Better than fixed-window for IoT traffic patterns.
- **Absolute delta for temp/pH** — percentage change is misleading near zero (e.g., 1°C → 2°C is 100% but trivial).
- **In-memory buffer with swap-flush** — new writes go to a fresh buffer during flush, avoiding head-of-line blocking.
- **First reading always passes spike check** — no baseline means nothing to spike against. Correct for cold starts.

See `enviro-ingest-design-doc.md` for the full design rationale.

## License

MIT
