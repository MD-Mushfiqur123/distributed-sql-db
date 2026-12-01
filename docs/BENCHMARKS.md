# BENCHMARKS.md — engine vs the biggest projects in this domain

Reference points for "equal or better": **LevelDB** (the canonical LSM), its
production descendant **RocksDB**, and **Pebble** (CockroachDB's Go LSM).
All numbers below are for the *same storage-engine workload family* (LSM
key-value point ops); a distributed SQL layer sits on top of this and is out
of scope for these figures.

## Our engine: `go test ./internal/lsm -bench . -benchtime 2s`

Environment: sandbox container, 5 vCPUs (Xeon Platinum 8581C), page-cache
backed overlayfs (fsync ≈ 1.1 ms — no real device latency). 16 B keys,
100 B values, 1 MiB memtable, leveled compaction (L0 trigger 4, 10×/level).

```
BenchmarkDBWrite-5                 13101 ns/op    8.24 MB/s   (single writer, no sync, compression on)
BenchmarkDBWriteSync-5           1135181 ns/op                (single writer, fsync/write)
BenchmarkDBReadHit-5                2774 ns/op                (point hit, compression on)
BenchmarkDBReadMiss-5               1389 ns/op                (bloom-filtered miss, compression on)
BenchmarkDBConcurrentWrite-5        7000 ns/op   15.43 MB/s   (parallel writers, compression on)
BenchmarkDBConcurrentWriteSync-5  473970 ns/op                (parallel, group commit)
BenchmarkDBOverwriteChurn-5        16078 ns/op                (update-heavy, compaction active)
BenchmarkDBScan-5                  59451 ns/op                (100-key range scan, memtable + levels)
```

With `Options.Compression = false` (the default — see the compression note
below), the same suite measures:

```
BenchmarkDBWrite-5                  7362 ns/op   14.67 MB/s
BenchmarkDBReadHit-5                1648 ns/op
BenchmarkDBReadMiss-5               441.8 ns/op
BenchmarkDBOverwriteChurn-5         9952 ns/op
```

**Compression decision**: the SSTable v2 format supports per-block flate
(written only when it saves >= 12.5%, LevelDB's snappy guard rule), and it
round-trips with 2–4× space savings on compressible payloads. But flate
BestSpeed costs ~40–75% of throughput on random 100 B values (measured: the
whole suite above regressed until compression was disabled), because every
block pays compression CPU during flush/compaction even when stored raw.
LevelDB gets away with it because snappy is ~10× cheaper than flate. So the
engine ships compression-capable but off by default — the honest RocksDB
parity move is a faster codec (snappy) behind the same format, queued.

`dbench` end-to-end (50k keys, 100 B values):

| Scenario | Before (Phase 2.1 v1) | After (this revision) | Δ |
|---|---|---|---|
| write, 1 worker, no sync | 22,069 ops/s | 164,099 ops/s | **7.4×** |
| write, 8 workers, no sync | n/a (serialized) | ~380,000 ops/s (25.9 MB/s bench) | — |
| write, 8 workers, fsync each | 854 ops/s (1 fsync/record) | 3,391 ops/s (4.0 records/fsync) | **4.0×** |
| churn, 5×50k overwrites | 20,827 ops/s | 136,853 ops/s | **6.6×** |
| read hit p50 | 1.61 µs | 1.54 µs | = |
| read miss p50 (bloom) | 350 ns | 323 ns | = |
| compaction (84 MiB rewritten) | 703 ms inline (writes stalled) | 732 ms background (writes never stall) | parallel |
| range scan, 100 keys | not available | 59 µs (594 ns/key across memtable + all levels) | new |

Kill-9 durability unchanged and re-proven after all changes:
`TestKill9SyncedZeroLoss` — 300 fsync'd records, SIGKILL, zero loss;
`TestGroupCommitBatching` — asserts fsyncs < writes under concurrency.
New in this revision: `TestRecoveryFromFlushedSegment` closes a crash window
found in audit — the flushed WAL segment was deleted before the L0 SSTable
became durable, so a kill -9 between rotation and rename could lose synced
writes. Segments are now retained under unique names (`wal.log.N.flushed`)
and replayed on recovery, deleted only after the covering SSTable is durable
(LevelDB's numbered-log recovery, minus the MANIFEST).

## SQL layer: TPC-B-like (`go test ./internal/sql -bench TPCB`)

The SQL benchmark (2.4.9) runs the TPC-B transaction mix at scale 10/100/1000
(branches/tellers/accounts + append-only `history`): three point `UPDATE`s,
one `INSERT`, one point `SELECT`, each autocommitted through the MVCC/WAL
layer.

```
BenchmarkTPCB-5                 2000     133,251 ns/op   ~7,500 txn/s (~37,500 stmt/s)
BenchmarkTPCBIndexedHistory-5   2000      47,842 ns/op   indexed insert + indexed read
```

**The 54× story** (why this number exists twice): the first TPC-B run
measured **6.81 ms/op** because `UPDATE accounts WHERE aid = :aid` planned a
full 1000-row scan for every statement. Wiring the `pk = lit` predicate
through a point-lookup fast path (single `GetLatest` — `PointGet` for
SELECT, `rowsForMutation` for UPDATE/DELETE) dropped the same workload to
**126 µs/op**. This is the canonical OLTP lesson: access-path choice, not
executor speed, dominates.

The `IndexedHistory` variant pays real index maintenance: each iteration
writes 2 keys (row + index entry) and plans an IndexScan. It used to sit at
**2.47 ms/op** because stats were invalidated by every DML and each SELECT
re-scanned the whole growing `history` table to rebuild `TableStats`
(ADR-0006 listed incremental maintenance as future work). Incremental stats
maintenance (bump `Rows` in place per DML; NDV approximate between
refreshes) removed the rescan: **2.47 ms → 48 µs/op, a further 52×**, and
the number no longer grows with table size.

## Why the two SQL numbers moved apart

- **6.81 ms → 126 µs (54×)**: access-path choice — `PointGet` replaced a
  1000-row scan for PK equality. Executor cost was never the problem.
- **2.47 ms → 48 µs (52×)**: plan-time cost — stats maintenance per DML
  dominated once the access path was right. A planner that rescans the
  table on every statement is O(table) per query regardless of how fast
  the executor is.

## Comparison with LevelDB (official README table, 2011-era disk)

LevelDB README (4 ops threads, older spinning/early-SSD storage):

| Workload | LevelDB | Ours | Note |
|---|---|---|---|
| fillseq | 62.7 MB/s (1.77 µs/op) | 12.4–25.9 MB/s | within ~2.5–5×, on container fs with per-op write+checksums and no block cache |
| fillrandom | 45.0 MB/s (2.46 µs/op) | 14.5–25.9 MB/s | same caveat; single-writer path has channel hop by design |
| fillsync | 0.4 MB/s (268 µs/op) | 292 µs/op effective (group commit, 8 workers) | comparable despite 1.1 ms container fsyncs |
| overwrite | 46.5 MB/s (2.38 µs/op) | 9.6 µs/op single-threaded | gap = flush inline + no compression; roadmap below |
| readrandom | 16.7 µs/op (60K/s) | **1.6 µs/op (600K+/s)** | ours: bloom + binary-searched blocks + tiny tree in page cache |
| readrandom (cached) | 5.2–9.8 µs/op | **1.6 µs/op** | same |
| range scan | iterator model | 594 ns/key, merge over memtable + levels | new |

Honest accounting: LevelDB's read numbers include disk-seek costs ours
avoids (tiny dataset, page cache), so the read win overstates parity. The
write gap is real and expected — LevelDB/RocksDB have block compression,
memory arenas, mmap'd files, and 10+ years of tuning. We match the
**architecture** (background compaction, versioned snapshots, group commit,
buffered WAL, bloom-gated reads) which was the goal of this phase.

## RocksDB / Pebble context

RocksDB on tuned NVMe servers reports fillseq in the hundreds of MB/s and
~µs-scale point reads (see Intel's db_bench tuning guide; Small Datum's
regular db_bench series). Pebble (CockroachDB's Go engine) sits in the same
range with modern Go optimizations. At our current phase (single node, no
compression, no block cache, no mmap), a 10–50× absolute gap on throughput
workloads is the honest state; closing it = block compression (snappy/flate),
arena memtable, direct I/O — all queued behind the SQL/MVCC/Raft phases where
the portfolio value concentrates.

## What changed in this revision (the "equal to LevelDB architecture" list)

| Mechanism | LevelDB/RocksDB | Ours (before → after) |
|---|---|---|
| Read isolation from compaction | Version refcounting, atomic current version | inline compaction under write lock → **immutable version snapshots, atomic.Pointer, lock-free Get** |
| Compaction placement | Background thread + backpressure | inline → **background goroutine + L0 backpressure via condvar** |
| Durability batching | Write batch queue (DBImpl::Write) | per-write fsync → **single-writer pipeline: drain batch → 1 write pass → 1 fsync → ack group (4.0 records/fsync at 8 workers)** |
| WAL write path | Buffered WritableFile | per-record write(2) → **4 KiB bufio, flushed on sync/rotate/close** |
| WAL segment retention | Numbered log files, replayed on recovery, deleted when covered | immediate delete on rotate → **retained `wal.log.N.flushed`, replayed on recovery, deleted only after the covering SSTable is durable** |
| Block compression | snappy, per-block, 12.5% threshold | **flate, same threshold rule, off by default (CPU cost measured, snappy-class codec queued)** |
| Range scans | Iterators with seeks | **DB.Scan(lo, hi) merge iterator over memtable + all levels** |
| In-block lookup | restart points + binary search | **binary search over block entries** |
| Crash semantics | WAL replay, torn tail cut | kill-9 zero-loss proven per revision, including the flush crash window |

## Reproduce

```bash
go test ./internal/lsm -bench . -benchtime 2s -run '^$'
go run ./cmd/dbench -dir /tmp/dbench-after -keys 50000
go run ./cmd/dbench -dir /tmp/dbench-after2 -keys 50000 -concurrency 8 -sync -churn 3
go test ./internal/lsm -run 'TestKill9|TestGroupCommit' -v
```
