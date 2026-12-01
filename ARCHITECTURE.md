# ARCHITECTURE

A from-scratch distributed SQL database in Go, standard library only,
built flagship-style in phases. This document is the map: how the layers
stack, what talks to what, and where the guarantees come from.

```
            ┌─────────────────────────────────────────────┐
SQL layer   │ parser → planner (heuristic optimizer) →    │
            │ Volcano executor (Phase 2.4, docs/SQL.md)   │
            ├─────────────────────────────────────────────┤
Txn layer   │ MVCC version chains, snapshot/serializable  │
            │ isolation, GC (Phase 2.3, docs/MVCC.md)     │
            ├─────────────────────────────────────────────┤
Consensus   │ Raft per shard: election, replication,      │
            │ snapshots (Phase 2.5, docs/RAFT.md)         │
            ├─────────────────────────────────────────────┤
Distributed │ hash sharding over Raft groups, 2PC         │
            │ presumed abort (Phase 2.6, DISTRIBUTED.md)  │
            ├─────────────────────────────────────────────┤
Storage     │ LSM tree: skiplist memtable, SSTables,      │
            │ bloom filters, leveled compaction, WAL      │
            │ (Phases 2.1–2.2, STORAGE.md + WAL.md)       │
            └─────────────────────────────────────────────┘
```

## Data flow: one INSERT

1. **SQL layer** lexes/parses → AST → plan (`InsertStmt` → executor writes
   rows into the engine).
2. **MVCC** stamps the row's key with the transaction timestamp
   (ts-encoded key) so version chains form naturally in the LSM.
3. **LSM** appends the mutation to the **WAL** (CRC'd record; group commit
   coalesces fsyncs), then inserts into the **skiplist memtable**.
4. Memtable full → rotate WAL, flush an immutable **SSTable** (L0), signal
   the background **leveled compactor**.
5. With replication (2.5/2.6), step 3 happens only after the shard's Raft
   group commits the log entry — the LSM is the state machine, the Raft log
   is the source of truth.

## Data flow: one SELECT

1. Parse → plan. The heuristic optimizer pushes predicates down, picks
   **HashJoin** for equi-joins (build side = smaller table), NestedLoop for
   non-equi, hash aggregation for GROUP BY; `EXPLAIN` prints the tree.
2. The Volcano executor (`Open/Next/Close` iterators) walks the plan.
3. Each scan reads: memtable → (bloom-filtered) SSTables L0→Ln, merging
   newer-over-older; under MVCC the scan resolves the snapshot's version
   per key.

## Guarantees and where they come from

| Guarantee | Mechanism |
|---|---|
| Crash-safe durable writes | WAL prefix validity (CRC + torn-tail truncation) + fsync-before-ack (group commit) |
| Zero data loss on `kill -9` | replay tests with real child-process SIGKILL (WAL.md report) |
| Snapshot isolation / serializable | MVCC version chains + SSI-style conflict detection |
| No split-brain | Raft majority commit; minority writes provably cannot commit |
| Linearizable reads | reads log-appended and serialized through commit order (raft §8) |
| Cross-shard atomicity | 2PC presumed abort; data applied only in phase 2, one Raft batch per shard |
| No stale-writeback | coordinator per-key locks + in-doubt pending drain (DISTRIBUTED.md) |

## Deliberate simplifications (v1)

- Fixed hash sharding, no rebalancing (range sharding is v2).
- Coordinator is fixed at shard 0 for 2PC decisions.
- Reads go through the log (one round-trip + fsync); ReadIndex/lease reads
  are future work.
- Membership changes (Raft §6) not implemented.
- The distributed tests run on an in-memory transport; fidelity limits are
  documented in DISTRIBUTED.md.
- Executor is row-at-a-time Volcano; vectorization deferred (SQL.md).

## ADR index

- [ADR-0001](docs/adr/0001-storage-engine-lsm-vs-btree.md) — LSM over B-tree
- [ADR-0002](docs/adr/0002-compaction-strategy.md) — leveled compaction
- [ADR-0003](docs/adr/0003-query-execution-volcano.md) — Volcano executor
- [ADR-0004](docs/adr/0004-raft-over-paxos.md) — Raft over Paxos
- [ADR-0005](docs/adr/0005-mvcc-over-2pl.md) — MVCC over 2PL

## Test map

| Layer | Proof |
|---|---|
| Storage | benchmarks (docs/BENCHMARKS.md), kill-9 zero-loss tests |
| MVCC | isolation demo, concurrent txn suite, GC tests |
| SQL | 11 semantic tests (NULL logic, aggregates, joins, EXPLAIN) |
| Raft | election/replication/partition/kill/snapshot + linearizability checker |
| Distributed | sharding, 2PC atomicity/abort, failover, presumed-abort recovery, Jepsen nemesis |
