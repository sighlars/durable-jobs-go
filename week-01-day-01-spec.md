# Week 1 Day 1 — Requirements + Design BEFORE code

## 1. Requirements (read this, don't code yet)
Build `go-api`: a Task API with Postgres.
- `POST /tasks` (validate title, 400 on bad input), `GET /tasks`, `GET /tasks/:id`, `PATCH /tasks/:id`, `DELETE /tasks/:id`
- Every write in a transaction where it matters. Migrations in `migrations/`. Config from env.
- Acceptance: `go test ./...` passes, `EXPLAIN` shows index use on lookup, bad input returns 400 with JSON error.

Terms today (2 only): **Indexing + Normalization.**
- Indexing: a B-tree that lets Postgres find rows without scanning all. Missing index = sequential scan = slow at scale.
- Normalization: one fact in one place (tasks table, no duplicated user strings). Denormalize later only for measured reads.

## 2. Architecture (study this diagram first)

```mermaid
flowchart LR
  Client -->|HTTP JSON| API[Go net/http API]
  API -->|validate| Handler[Handlers + Validation]
  Handler -->|query| Pool[pgx Pool max 10]
  Pool --> DB[(Postgres: tasks)]
  API -->|migrate on boot| MIG[migrations/]
```

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API
  participant P as Pool
  participant D as Postgres
  C->>A: POST /tasks {title}
  A->>A: validate title
  A->>P: INSERT ... RETURNING *
  P->>D: exec in tx
  D-->>P: row
  P-->>A: task
  A-->>C: 201 + JSON
```

ER: `tasks(id UUID PK, title TEXT NOT NULL, done BOOL DEFAULT false, created_at TIMESTAMPTZ)` + index on `created_at`. That's it — no second table yet (normalization stays trivial on purpose).

## 3. Copy-paste prompt for OpenCode (Day 1 only)
Paste this whole block to your agent after reading the diagrams:

> Scaffold a Go module `go-api` with net/http (no framework), pgx pool, env config (DATABASE_URL, PORT), migrations folder with one SQL file creating tasks table above plus index on created_at, handlers for the 5 routes with JSON validation (400 on bad input), graceful shutdown on SIGTERM, and table-driven tests for handlers. Explain where connection pooling is configured and what happens when the pool is exhausted.

## 4. Verify (paste outputs back to me)
```
go test ./... -count=1
go vet ./...
psql $DATABASE_URL -c "EXPLAIN ANALYZE SELECT * FROM tasks WHERE id='...';"
```
Pass = tests green + you can point at pool size in code + you can read one line of EXPLAIN.

## 5. Explain-back (no notes, out loud)
1. What does the index on created_at speed up and what does it slow down (writes)?
2. Why is tasks in one table the normalized choice here, and when would you denormalize?
3. What happens when 100 concurrent requests hit a pool of 10?

Tomorrow (Day 2): composite/covering indexes + query planner reading your real EXPLAIN output + auth.
