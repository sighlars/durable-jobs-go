# DECISIONS.md — every architecture call, with reasoning

Format: Decision | Why | Cost we accept | Lesson tied

## Day 1 lock-ins

1. **One bounded pgx pool (default 10 conns), requests wait → timeout → error**
   Why: Postgres caps total connections; one choke point = measurable backpressure instead of N pools multiplying into the DB.
   Cost: requesters queue during spikes.
   Pain drill: what's the Acquire wait timeout on a 2-core box? (Q pending)

2. **Fail fast under load: 429 when queue full, 503 when dependency (DB) is down; clients retry with backoff**
   Why: backpressure > OOM. Countable errors beat dead process.
   Cost: visible client errors during spikes.

3. **Validation in handler; DB constraints are the last net, not the validator**
   `''`, `"   "`, >500 chars, >1MB body → 400 at handler. NOT NULL does NOT catch ''.
   Lesson: '' (empty string) ≠ ' ' (one space char) ≠ NULL (absence).

4. **IDs: UUID for public path values (`/jobs/{id}`), not BIGSERIAL**
   Why: serials leak counts, invite iteration, collide on database fork; UUID does none.
   Sorting is by created_at DESC, not ID.

5. **`updated_at` column from day one**
   Why: "when did status last change" + "how long did it run" both need it;
   without it stuck jobs (W5) are undebuggable.

6. **`status TEXT` (not `done BOOLEAN`), DB CHECK enforces allowed values**
   Why: statuses pending→running→done/failed arrive in W3; text now = no migration later.
   Cost: every writer must be status-aware today.

7. **No index on created_at now; add when a measured read demands it**
   Why: workload is insert/update-heavy; index taxes every write to quicken an
   occasional list that stays fast via seq scan under 10k rows.
   Rule: we add indexes when READ volume grows and EXPLAIN ANALYZE shows Seq Scan
   on a query users actually hit — never for imagined load.

8. **DB credentials never hardcoded in compose; move to gitignored `.env` before deploy**
   Why: `docker-compose.yml` is committed today — the password is already in git history.
   Cost: one extra file + `.gitignore` entry now; a leaked secret is unrecoverable later.

9. **API waits for DB health (`depends_on: condition: service_healthy`)**
   Why: "container started" != "Postgres accepts connections" — they race by seconds.
   Boot sequencing, not monitoring. Same reason DB-down → 503 in decision #2.

