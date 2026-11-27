# durable-jobs-go

Durable job-execution service in Go and Postgres with bounded worker pools, lease recovery, idempotent submissions, load shedding, and Prometheus metrics.

## Features
- **Durable Postgres Queue:** Jobs persist across restarts (`pending -> running -> done | failed`) with `FOR UPDATE SKIP LOCKED` claiming and lease expiration recovery.
- **Bounded Worker Pool:** Configurable `WORKER_CONCURRENCY`, per-job timeouts, automatic lease renewal, exponential backoff with jitter, and graceful `SIGTERM` drain.
- **Idempotency & Validation:** `Idempotency-Key` header or `idempotency_key` body field deduplicates submissions; 1 MiB request body cap and strict JSON validation.
- **Load Shedding & Auth:** Bounded in-flight request semaphore (`429 Too Many Requests` when saturated) and optional Bearer token authentication (`API_TOKEN`).
- **Observability:** Structured `slog` logging, `/healthz`, `/readyz`, and Prometheus text metrics at `/metrics`.

## Quick Start

```bash
cp .env.example .env
docker compose up --build
```

Run tests locally:

```bash
go test -race -count=1 ./...
go vet ./...
```
