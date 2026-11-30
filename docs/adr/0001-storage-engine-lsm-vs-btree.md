# ADR-0001: Storage engine — LSM tree vs B-tree

Status: Accepted
Date: 2026-02-13
Phase: 2.1

## Context

The flagship distributed SQL database needs a single-node storage engine that
will later sit under Raft replication and MVCC. The dominant engine choices
are a B-tree family (InnoDB, PostgreSQL heap+index, SQLite) and an LSM-tree
family (LevelDB, RocksDB, CockroachDB's Pebble).

## Decision

Adopt an **LSM tree** (memtable skip list → WAL → immutable SSTables →
leveled compaction).

## Rationale

| Concern | LSM tree | B-tree |
|---|---|---|
| Write throughput | Append-only; sequential I/O; no in-place updates | In-place page updates + write-ahead logging of each change; random I/O |
| Read amplification | Higher: memtable + up to 7 levels of tables, bloom-gated | Low: one tree descent |
| Write amplification | Compaction rewrites data (~10–30× typical for leveled) | Page splits/rewrites (~2–4×) |
| Space amplification | Bloom + stale versions until compacted; tombstones | Fragmentation; fill factor |
| Compression | Natural: immutable blocks compress well | Harder: pages mutated in place |
| Crash recovery | WAL replay into memtable; SSTables immutable | WAL + partial-page handling |
| Fit with MVCC/Raft | Versions are just entries with sequence numbers — compaction GCs old versions | Requires separate version chains (PostgreSQL) or undo logs (InnoDB) |

The workload profile that matters for this project — high ingest from a
distributed log, snapshot reads, background GC of old MVCC versions — matches
the LSM design used by CockroachDB/TiKV. Read amplification is acceptable at
our data sizes and is controlled by bloom filters and leveled compaction
(ADR-0002).

The memtable itself uses a skip list rather than a B-tree: probabilistic
balancing keeps the write path allocation-light and lock scope small, and the
sorted `Ascend` walk feeds SSTable construction directly.

## Consequences

- We must implement and tune leveled compaction (ADR-0002) and watch write
  amplification in benchmarks.
- Reads need bloom filters + per-table indexes to stay flat-latency.
- MVCC (Phase 2.3) will reuse the sequence-number ordering already present in
  every entry.
- B-tree remains a candidate for a future secondary-index story; ADR to be
  revisited if point-read latency dominates workloads.

## References

- O'Neil et al., *The Log-Structured Merge-Tree*, 1996.
- Alex Petrov, *Database Internals*, Part I (LSM vs B-tree deep dive).
- LevelDB design doc; RocksDB wiki (RocksDB: LSM vs B-tree trade-offs).
