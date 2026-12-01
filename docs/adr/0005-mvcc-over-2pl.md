# ADR-0005: MVCC (snapshot isolation) over 2PL for the SQL layer

Status: accepted (Phases 2.3–2.4)

## Context

The SQL executor needs concurrency control for concurrent transactions.
Candidates: two-phase locking (2PL, pessimistic) and multi-version
concurrency control (MVCC, optimistic reads + versioned writes).

## Decision

MVCC with per-key version chains over the LSM engine; snapshot isolation
with serializable escalation (write-write + read-write conflict detection),
per Phase 2.3 (docs/MVCC.md).

## Rationale

- **Readers never block writers, writers never block readers** — with our
  LSM engine this is nearly free: versions ARE LSM entries under distinct
  timestamps; snapshot reads are a prefix scan of the version chain.
- 2PL would add a lock table, dead-lock detection, and blocking reads on
  every hot key — the exact pathology the benchmarks punish.
- Snapshot isolation matches how the distributed layer already thinks
  (Raft serializes writes; the transactional history is versioned by log
  index), so the SQL layer and replication layer compose naturally.
- Write skew: covered by SSI-style read-write conflict detection
  (Cahill et al.), making serializable available as an escalation — see
  MVCC.md for the demo of read committed vs snapshot vs serializable.

## Consequences

- Old-version GC required (implemented: watermark-based, MVCC.md §GC).
- Long snapshots pin versions and grow the memtable — bounded by GC tests.
- 2PL remains the right tool only if we later need strict two-phase
  semantics for cross-node distributed SQL (2.6's 2PC uses its own per-key
  locks at the coordinator instead).
