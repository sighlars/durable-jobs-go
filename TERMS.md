# Term Mastery Map — from "can't explain" to "can defend in interview"

**How to use:** Each week covers 6-8 terms. For each term you must write: (1) 2-sentence definition, (2) where it appears in YOUR project, (3) what breaks if you get it wrong. No term counts until you do all three.

## Tier 1 — Must explain for any backend job (W1-4)
- [ ] Indexing — W1. Why query without index is slow. Show EXPLAIN before/after.
- [ ] Normalization / Denormalization — W1. When you joined vs duplicated.
- [ ] ACID — W1. Which transaction in your API is atomic.
- [ ] Connection Pooling — W1. What happens with 1000 reqs, pool=10.
- [ ] Secondary / Composite / Covering Index — W2. One real composite index you added.
- [ ] Query Planner — W2. Read one EXPLAIN ANALYZE output.
- [ ] MVCC / Snapshot Isolation — W3. Why readers don't block writers in Postgres.
- [ ] Dirty Read / Phantom Read / Read Skew — W3. Which isolation level prevents which.
- [ ] Optimistic vs Pessimistic Locking — W3. Where you used one (e.g. job claim).
- [ ] Deadlock — W3. Reproduce one, show logs.
- [ ] Backpressure — W3. Bounded queue full → what? Drop, block, shed?
- [ ] Idempotency — W4. Double-submit test proof.
- [ ] WAL / Checkpointing — W4. Why restart doesn't lose committed jobs.
- [ ] Rate Limiting / Throttling — W4. Where you protect the API.

## Tier 2 — Must explain for infra/platform roles (W5-6)
- [ ] Leader–Follower Replication / Read Replicas — W5.
- [ ] Caching — W5. Cache-aside in your service, invalidation rule.
- [ ] Load Balancing — W5. Round-robin vs least-conn, retry safety.
- [ ] Horizontal vs Vertical Scaling — W5.
- [ ] HA / Failover — W5. Health check → failover drill.
- [ ] Circuit Breaker — W6.
- [ ] Hot Partition / Hash vs Range Partitioning — W6.
- [ ] Consistent Hashing — W6 (concept + diagram).
- [ ] CDC / Logical vs Physical Replication — W6 (concept).
- [ ] B-tree vs LSM Tree / Compaction — W6 (concept: Postgres vs Redis/LSM).

## Tier 3 — Concept-level, defend tradeoffs not internals (W7-8)
- [ ] CAP Theorem / BASE / Eventual vs Strong Consistency — W7.
- [ ] Quorum / Consensus (Raft) — W7 concept.
- [ ] 2PC (3PC only as contrast) — W7 concept.
- [ ] Split-Brain — W7.
- [ ] Rebalancing / Resharding / Data Locality — W8 concept.
- [ ] Geo-replication / Federation — W8 concept.
- [ ] Columnar vs Row Storage / Data Lake vs Warehouse / Time-series Partitioning — W8 concept.
- [ ] Clustering / Materialized Views / Bloom Filter / Cost-based Optimizer / Lock Escalation / Write Skew / Data Skew / Schema Evolution / Schema Registry / Data Migration — W8: one-line each + one deep-dive of your choice.

## Daily explain-back prompt (use every day)
> "In my own words, without notes: what is X, where is it in my project, what breaks if I remove it?"
If you hesitate >10s, you don't know it yet. Re-drill tomorrow.
