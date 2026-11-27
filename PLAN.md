# 60-Day Systems Sprint — 2-3h/day, Paid Backend ASAP

**Rules:** I lead, you execute. Every day I give you: spec + diagram + copy-paste prompt + acceptance test. You never invent prompts from zero.
**Method:** Requirements → Design (mermaid) → Guided build → Verify → Explain-back in your own words.

## Daily template (150 min)
| Block | Time | What |
|---|---|---|
| 1. Concept | 25m | 1-2 terms only, tied to today's build. No tutorial hell. |
| 2. Design | 20m | Read my spec + mermaid, gather requirements, ask questions |
| 3. Build | 65m | Run my copy-paste prompt in agent, then fix by hand |
| 4. Verify + Explain | 25m | Run tests/race/bench, then explain aloud without notes |
| 5. Jobs | 15m | 2 apps/day or 1 DM or 1 portfolio polish (rotate) |

Weekly: 5 build days + 1 interview/drill day + 1 ship/review day.

## 8 weeks at a glance

**W1-2: Hireable backend (Go API + Postgres).**
Ship: `go-api` with CRUD, migrations, validation, auth, tests, Docker Compose, deployed.
Interview terms: Indexing, Normalization/Denormalization, ACID, Connection Pooling, Secondary/Composite/Covering Index, Query Planner, Data Migration, Schema Evolution.
Exit: deployed URL + README + `go test ./...` green.

**W3-4: Concurrency + durable queue.**
Ship: bounded worker pool + persistent jobs in Postgres, states, retries, graceful shutdown, Python client.
Terms: Backpressure, Idempotency, Dirty/Phantom/Read skew, Optimistic/Pessimistic Locking, Deadlock, MVCC/Snapshot Isolation, WAL/Checkpointing, Throttling/Rate Limiting.
Exit: kill -TERM mid-flight → restart → no lost jobs; double-submit → no duplicate effect; `-race` clean.

**W5-6: System hardening.**
Ship: same service + Redis (queue/leases), structured logs, /healthz, Prometheus metrics, Grafana.
Drills: worker crash, DB outage, slow job, retry storm, overloaded queue. Write what broke + metric + fix.
Terms: Leader-Follower, Read Replicas, Caching, Load Balancing, Horizontal/Vertical Scaling, HA/Failover, Circuit Breaker, CDC/Logical vs Physical Replication, Hot Partition/Hash vs Range Partitioning, Consistent Hashing.
Exit: dashboard screenshot + incident doc + load numbers (p50/p95/p99).

**W7-8: Operate + get hired.**
Ship: CI, deploy, secrets, alerts, approval flag + audit log (agent-runtime slice).
Terms: CAP/BASE/Eventual vs Strong Consistency, Quorum/Consensus (Raft concept only), 2PC (concept), Split-Brain, Rebalancing/Resharding, Compaction (LSM vs B-tree concept), Geo-replication/Federation (concept), Columnar vs Row, Time-series Partitioning (concept).
Exit: one repo, one article, 40+ applications logged, interview stories ready.

What we deliberately defer: 3PC, Materialized Views deep-dive, Bloom Filter internals, Cost-based Optimizer internals, Data Lake/Warehouse design, Schema Registry ops, K8s/Kafka/Terraform. Concept-only unless a JD demands it.

## How prompting works (you never guess)
1. I write SPEC.md with requirements + mermaid + acceptance tests.
2. I give you 1 copy-paste prompt for OpenCode.
3. You paste, run, read diff, fix.
4. You run my verify commands, paste output back, explain in your words.
5. If you can't explain it, we don't move on — we drill it.

## Evidence per project (README must have)
Problem, architecture mermaid, setup, design decisions, test instructions, bench method + real numbers, failure handling, limitations, future work.

---

## Appendix A: Fanout (added — was missing)

You must be able to build and explain all three shapes by hand:

1. **Boss → workers (fan-out):** one producer, N workers, bounded channel. Backpressure lives here.
2. **Workers → collector (fan-in):** N workers send to one results channel. Owner closes it only after all workers done (WaitGroup).
3. **Pipeline:** stage1 → stage2 → stage3, each stage is a bounded fan-out. Slowest stage sets throughput — that is where you add workers or batching.

```mermaid
flowchart LR
  P[Producer] --> Q[(bounded queue)]
  Q --> W1[worker 1]
  Q --> W2[worker 2]
  Q --> WN[worker N]
  W1 --> R[(results)]
  W2 --> R
  WN --> R
  R --> C[Collector]
```

Rules (non-negotiable):
- Queue always bounded. Unbounded = OOM under load.
- Never `close` a channel from the consumer side. Producer closes, or WaitGroup-guarded closer closes fan-in.
- Cancellation via `context.Context` flows producer → workers → collector. Workers check `ctx.Done()` and stop leaking goroutines.
- Limit in-flight work with semaphore (buffered channel or `golang.org/x/sync/errgroup` with `SetLimit`), not by spawning goroutines per request.
- Drill: workers=1/4/32 benchmark, queue full test (block vs drop vs shed with metrics), cancel mid-flight test, `-race` always.

Where it lands: W3-4 worker pool, W5-6 pipeline stages (fetch → process → store), W7-8 agent job fan-out with per-job timeout + approval gate.

New terms to master: Fan-out / Fan-in, Pipeline, Semaphore, ErrGroup, Backpressure (revisit), Load Shedding.

## Appendix B: Running large load on small crooked hardware

Goal: correct first, then max out what you have. No new hardware, no magic.

**1. Measure before touching anything (classics: Jain — The Art of Computer Systems Performance Analysis).**
- `go test -bench . -benchmem`, `pprof` CPU + heap, `EXPLAIN ANALYZE`, basic OS counters. One bottleneck at a time. Write the number down before and after.

**2. The classic optimization order (Knuth; Stevens; Patterson & Hennessy; Gray & Reuter; Silberschatz):**
1. **Fewer syscalls, fewer allocations:** reuse buffers (`sync.Pool`, `bytes.Buffer`), stream instead of slurp, `encoding/json` once not per retry.
2. **Reuse connections:** pgx pool sized to hardware (start: `maxConns = 2xCPU`, measure), HTTP keep-alive, prepared statements. New connection per request dies first on small boxes.
3. **Batch the expensive thing:** batch DB inserts, batch Redis ops (pipeline), batch fsyncs. One write of 100 rows beats 100 writes.
4. **Bound everything:** bounded queues, bounded pools, timeouts on every I/O, shutdown with drain. Crooked hardware fails via OOM and fd exhaustion — bounds turn crashes into countable errors.
5. **Cache deliberately:** in-memory LRU for hot reads + Redis for shared, always with invalidation rule + TTL + stampede guard (singleflight). Cache without invalidation story is a bug.
6. **Shed load to stay alive:** rate limit at edge, drop or defer non-critical work when queue full, circuit-break sick upstreams, retry with exponential backoff + jitter (never tight loop). A 503 you control beats an OOM you don't.
7. **Push work out of request path:** accept → enqueue → 202, worker does the heavy job. Request path stays thin and measurable.
8. **Tune Postgres for small RAM:** one composite/covering index for your hot query (not five), `VACUUM` understanding via WAL/checkpointing, avoid `SELECT *` + N+1. Read one `EXPLAIN` per week by hand.
9. **OS-level (Stevens APUE/UNP; Tanenbaum; Patterson & Hennessy):** file descriptors (`ulimit -n`), sockets in TIME_WAIT, keep-alive + idle timeouts, signals (TERM vs KILL), page cache vs heap. Diagnose with `ss`, `ps`, `/proc`, `dmesg` when it falls over.

**3. Prove it on your box:** every perf claim needs `rps, p50/p95/p99, CPU%, mem` before/after. Publish the bad runs too.

**4. Ancient textbooks only (no new-age listicles):**
- Knuth — *The Art of Computer Programming* (complexity, data structures — why your queue/index choice matters)
- Stevens — *Advanced Programming in the UNIX Environment* + *UNIX Network Programming Vol.1* (processes, signals, fds, sockets, timeouts)
- Patterson & Hennessy — *Computer Architecture: A Quantitative Approach* (caching, locality, throughput vs latency)
- Tanenbaum — *Modern Operating Systems* + *Computer Networks* (scheduling, memory, TCP)
- Gray & Reuter — *Transaction Processing* (ACID, WAL, recovery — the durable-jobs bible)
- Silberschatz (Korth/Sudarshan) — *Database System Concepts* (indexing, isolation, query planning)
- Jain — *The Art of Computer Systems Performance Analysis* (measure, don't guess)
- Comer — *Internetworking with TCP/IP* (what is actually on the wire)
- Dragon book (Aho/Sethi/Ullman) — only if you touch parsing/codegen; otherwise skip.

How to use them: one chapter tied to one failure you just hit. OOM → Tanenbaum memory + Stevens fds. Slow query → Silberschatz indexing + EXPLAIN. Lost job on crash → Gray & Reuter WAL/recovery. Never read cover-to-cover during sprint.
