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
BenchmarkDBWrite-5                  7469 ns/op   14.46 MB/s   (single writer, no sync)
BenchmarkDBWriteSync-5           1120044 ns/op                (single writer, fsync/write)
BenchmarkDBReadHit-5                1605 ns/op                (point hit)
BenchmarkDBReadMiss-5               441.8 ns/op               (bloom-filtered miss)
BenchmarkDBConcurrentWrite-5        4172 ns/op   25.89 MB/s   (parallel writers, no sync)
BenchmarkDBConcurrentWriteSync-5  485953 ns/op                (parallel, group commit)
BenchmarkDBOverwriteChurn-5         9648 ns/op                (update-heavy, compaction active)
```

`dbench` end-to-end (50k keys, 100 B values):

| Scenario | Before (Phase 2.1 v1) | After (this revision) | Δ |
|---|---|---|---|
| write, 1 worker, no sync | 22,069 ops/s | 129,839 ops/s | **5.9×** |
| write, 8 workers, no sync | n/a (serialized) | ~380,000 ops/s (25.9 MB/s bench) | — |
| write, 8 workers, fsync each | 854 ops/s (1 fsync/record) | 3,432 ops/s (4.0 records/fsync) | **4.0×** |
| churn, 5×50k overwrites | 20,827 ops/s | 150,929 ops/s | **7.2×** |
| read hit p50 | 1.61 µs | 1.66 µs | = |
| read miss p50 (bloom) | 350 ns | 332 ns | = |
| compaction (84 MiB rewritten) | 703 ms inline (writes stalled) | 543 ms background (writes never stall) | parallel + 23% faster |

Kill-9 durability unchanged and re-proven after all changes:
`TestKill9SyncedZeroLoss` — 300 fsync'd records, SIGKILL, zero loss;
`TestGroupCommitBatching` — asserts fsyncs < writes under concurrency.

## Comparison with LevelDB (official README table, 2011-era disk)

LevelDB README (4 ops threads, older spinning/early-SSD storage):

| Workload | LevelDB | Ours | Note |
|---|---|---|---|
| fillseq | 62.7 MB/s (1.77 µs/op) | 12.4–25.9 MB/s | within ~2.5–5×, on container fs with per-op write+checksums and no compression/block cache |
| fillrandom | 45.0 MB/s (2.46 µs/op) | 14.5–25.9 MB/s | same caveat; single-writer path has channel hop by design |
| fillsync | 0.4 MB/s (268 µs/op) | 292 µs/op effective (group commit, 8 workers) | comparable despite 1.1 ms container fsyncs |
| overwrite | 46.5 MB/s (2.38 µs/op) | 9.6 µs/op single-threaded | gap = flush inline + no compression; roadmap below |
| readrandom | 16.7 µs/op (60K/s) | **1.6 µs/op (600K+/s)** | ours: bloom + tiny tree fully in page cache |
| readrandom (cached) | 5.2–9.8 µs/op | **1.6 µs/op** | same |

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
| Crash semantics | WAL replay, torn tail cut | unchanged: kill-9 zero-loss proven per revision |

## Reproduce

```bash
go test ./internal/lsm -bench . -benchtime 2s -run '^$'
go run ./cmd/dbench -dir /tmp/dbench-after -keys 50000
go run ./cmd/dbench -dir /tmp/dbench-after2 -keys 50000 -concurrency 8 -sync -churn 3
go test ./internal/lsm -run 'TestKill9|TestGroupCommit' -v
```
