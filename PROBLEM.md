# PROBLEM.md — problem first, always (updated as we go)

## The problem (one sentence)
Engineers and agents submit work (tasks/jobs) to a service that must never lose it,
must survive crashes and restarts, and must execute it reliably with bounded
resources — observable enough to debug under load.

## What "reliably" means here
- Submitted work survives process restarts (durable)
- Crashes mid-execution don't strand work forever (leases/retries, W5)
- Duplicate submissions don't cause duplicate effects (idempotency, W4)
- Overload degrades gracefully (bounded queues, 429/503 — locked in D1)
- Behavior is measurable (metrics, latency percentiles, real failure drills)

## Phased scope (each phase is a hiring asset)
- W1-2: Tasks API (CRUD + validation + auth + tests + deploy) — the vehicle for
  Go/HTTP/SQL/validation discipline; interviews drill exactly this.
- W3-4: Same records become JOBS: statuses pending→running→done/failed, worker
  pool consumes them from Postgres, retries bounded, shutdown graceful.
- W5-6: Hardened system: Redis lease/queue, metrics, dashboards, failure drills.
- W7-8: Operated system: CI, deploy, alerts, agent-runtime slice (timeouts,
  tool allowlist, audit log, approval gate).

## Explicitly NOT this system (scope guard)
- Not a task manager UI / to-do product. "Tasks" are work records.
- Not a metrics/resource streaming system (that lead from your question is
  observability — W5-6 covers it for the service itself, not the client's CPU).
- Not distributed consensus. One API + workers + Postgres first; replication
  concepts are explain-level, not build-level, in W5-8.
