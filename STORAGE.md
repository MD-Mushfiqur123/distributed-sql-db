# STORAGE.md — Phase 2.1 Storage Engine: LSM Tree

Status: implemented (Phases 2.1.1–2.1.8, plus the WAL core of 2.2.1/2.2.3).

The storage engine is a log-structured merge-tree following
O'Neil et al. (1996), *"The Log-Structured Merge-Tree (LSM-Tree)"*.

## Package map

| Package | Role |
|---|---|
| `internal/skiplist` | MemTable — ordered in-memory structure (Pugh 1990) |
| `internal/bloom` | Per-SSTable probabilistic membership (Bloom 1970, Kirsch–Mitzenmacher 2006) |
| `internal/sstable` | Immutable on-disk sorted table format |
| `internal/wal` | Append-only write-ahead log with CRC per record |
| `internal/lsm` | Engine orchestration: write/read paths, flush, leveled compaction |
| `cmd/dbench` | Benchmark CLI (write throughput, read latency, compaction cost) |

## 2.1.1 MemTable — skip list

`internal/skiplist` implements a concurrent skip list (max level 16,
promotion probability 1/4) rather than a B-tree:

- O(log n) insert/get with no rebalancing — the write path is the hot path.
- `RWMutex` guarding structure mutation; readers traverse under `RLock`.
- Overwrites update the existing node in place; deletes insert a **tombstone**
  (entry with nil value).
- Each entry carries a monotonically increasing **sequence number** assigned
  by the engine; the counter survives flushes and restarts.

## 2.1.2 SSTable format

`internal/sstable` — immutable, sorted, checksummed:

```
[data block 0] ... [data block N] [index block] [filter block] [footer]

data block       : 1B method | payload   (0 = raw, 1 = flate)
data block entry : u16 klen | key | u32 vlen | value | u64 seq
index entry      : u16 klen | first key | u64 offset | u32 size
filter block     : bloom envelope (k, bit-array)
footer (56 B)    : magic(8) version(4) count(8) maxSeq(8)
                   indexOff(8) indexLen(4) filterOff(8) filterLen(4) crc32(4)
```

- Blocks are cut at a ~4 KiB (uncompressed) size threshold.
- **Block compression**: with `Options.Compression`, each block is
  flate-compressed and stored only when it saves ≥ 12.5% of the bytes — the
  same guard LevelDB applies to snappy. Off by default: on random 100 B
  values the compression CPU outweighs the savings (measured, see
  BENCHMARKS.md); a snappy-class codec behind the same format is queued.
- Point lookups binary-search the index to one block, then binary-search
  the block's sorted entries (collecting the newest seq among duplicates).
- The index stores the **first key** of every block, enabling binary search
  directly to one block per lookup.
- `crc32` (Castagnoli) covers the entire file body including index, filter,
  and footer-minus-CRC; any bit flip is detected at open time.
- `maxSeq` in the footer lets recovery floor the global sequence counter
  without scanning entries.
- Tombstones are encoded as entries with `vlen = 0`.

Filenames encode the level (`%06d-L%d.sst`), which is how levels are
recovered without a manifest (see ADR-0002 for the planned MANIFEST).

## 2.1.3 Bloom filter

One filter per SSTable, sized at 10 bits/key (~1% false-positive target,
measured ≈1.2% in tests; zero false negatives, enforced by test). Reads
consult it before touching a table's blocks, which is why misses cost
~466 ns even with multiple levels on disk.

## 2.1.4 Compaction — leveled

`internal/lsm/compaction.go` implements the **leveled** strategy
(LevelDB/RocksDB style; rationale in [ADR-0002](adr/0002-compaction-strategy.md)):

- L0: files straight from memtable flushes, key ranges overlap. Compaction is
  triggered when `len(L0) ≥ L0CompactionTrigger` (default 4) and merges **all**
  L0 files at once.
- L1..L6: non-overlapping files per level. Level target size grows by
  `LevelMultiplier` (10×) per level from `BaseLevelBytes` (4 MiB).
- A compaction merges one L≥1 file (round-robin compaction pointer) with all
  overlapping files of the next level via a **k-way heap merge** ordered by
  (key asc, seq desc).
- Shadowed older versions of a key are dropped; tombstones are dropped only
  when merging into the bottommost level (older versions cannot exist below).
- Output is split into ≤ 8 MiB files, written as `.tmp`, fsync'd, then
  atomically renamed.
- Compaction runs on a **background goroutine** and never blocks the write
  path directly. Level edits are published as copy-on-write edits to an
  immutable `version` snapshot (see §2.1.5); a single-compactor mutex
  guarantees at most one compaction at a time.
- **Backpressure**: when L0 reaches 2× its compaction trigger, writers block
  on a condition variable until the compactor broadcasts (LevelDB-style
  write stall).

## 2.1.5 Read path (lock-free via version snapshots)

The set of live tables is an immutable `version` snapshot
(`levels [][]*tableMeta`) published through an `atomic.Pointer`, exactly like
LevelDB's `Version`. Compaction and flush build a new version by applying an
edit (files added / deleted) to the current snapshot under a CAS loop; they
never mutate a snapshot readers may be used.

```
Get(key)
  1. memtable under db.mu.RLock → hit: return (tombstone ⇒ absent)
  2. v := version.Load()        — lock-free snapshot
     for each level L0..L6 in v:
       key-range check (min/max of table)  → skip table
       bloom filter MayContain             → skip table
       index binary search → in-block binary search → candidate
  3. answer = candidate with the highest sequence number
```

**Range scans** (`db.Scan(lo, hi, yield)`) merge the memtable (from the
first key ≥ lo, via a skiplist seek) with every level's overlapping tables
through the same k-way merge heap used by compaction, ordered (key asc,
seq desc): the first occurrence of each key is the newest version;
tombstones hide the key; older duplicates are shadow-skipped. nil `lo`/
`hi` mean unbounded. Measured 594 ns/key over a 100-key window spanning
memtable + all levels.

The highest-seq-wins rule across levels (instead of first-level-wins) makes
reads robust to crash windows during compaction without a MANIFEST; under
normal operation both rules agree.

## 2.1.6 Write path — single-writer pipeline with group commit

Every mutation is funneled through **one writer goroutine** that owns the WAL
file, the memtable, and the flush path. This is the same shape as LevelDB's
single writer thread, and it exists for a measured reason: the kernel
serializes `write()` against `fsync()` on the same inode, so per-writer
appends from many goroutines cannot be batched into one fsync (measured
records/fsync = 1.00 with a per-writer coordinator). Funneling them into a
single drainer restores batchability.

```
Put/Delete (any goroutine)
  throttle()                     — block if L0 ≥ 2× trigger
  enqueue writeReq               — buffered channel

writerLoop (1 goroutine)
  drain up to 4096 requests      — group
  mu.Lock: WAL appends + memtable inserts (in-order)
  mu.Unlock
  one log.Sync() if any member asked for durability
  ack every request              — group commit
  process flush requests; inline-flush when memtable ≥ MemTableBytes

flush:  rotate WAL (old segment retained as wal.log.N.flushed) →
        write L0 SSTable (tmp → fsync → rename) →
        publish version edit → swap memtable (seq carried over) →
        delete retained WAL segments → signal background compactor
compaction: background goroutine, see §2.1.4
```

Client-visible semantics: an ack returned from `Put` with `Sync=true` means
the record's fsync has completed; `Sync=false` acks once the record is in the
memtable and in the WAL's userspace buffer.

## 2.2 (early) WAL + crash recovery

- Record header: length + CRC32C; replay stops at the first torn or
  corrupted tail and the file is truncated, so a `kill -9` at any instant
  leaves a valid prefix.
- **Group commit is implemented (2.2.2)**: `Options.Sync = true` per-write
  fsyncs are coalesced by the single-writer pipeline (§2.1.6). Measured
  **4.0 records per fsync** under 8 concurrent durable writers (batch cap
  4096; the harness's inter-arrival time is the only thing keeping this from
  batching higher), lifting durable throughput from 854 to **3,244 ops/s**
  (3.8×) in dbench.
- The WAL has a 4 KiB userspace buffer (`bufio`): appends land in memory and
  are pushed to the kernel on flush/fsync/rotate. Unsynced records beyond
  what reached the kernel at crash time are lost by design — synced records
  are never lost.
- **Flush crash window closed**: rotation no longer deletes the old WAL
  segment. It is retained as `wal.log.N.flushed` (unique N per rotation) and
  replayed on recovery, then deleted only after the covering L0 SSTable is
  durably renamed. A `kill -9` between rotation and SSTable rename now
  recovers every synced record (`TestRecoveryFromFlushedSegment`).
- Recovery: replay all retained `wal.log.N.flushed` segments (oldest first),
  then the active `wal.log` → load SSTables from filenames → floor sequence
  counter from table footers → replay WAL into a fresh memtable.
- Proof by test: `TestKill9SyncedZeroLoss` spawns a child process that writes
  300 fsync'd records and SIGKILLs itself; the parent reopens and verifies
  **zero data loss**. `TestKill9UnsyncedPrefix` verifies the unsynced variant
  always recovers a clean, consistent prefix. Concurrency proofs:
  `TestConcurrentWritersGroupCommit` (8×150 durable writers, reopen verify),
  `TestGroupCommitBatching` (asserts fsyncs ≪ writes),
  `TestThrottleBackpressure` (L0 never exceeds 2× trigger under load).

## 2.1.7 Benchmark results

Machine: sandbox container, 5 vCPUs, page-cache-backed disk (no real fsync
latency — treat `WriteSync` as an upper bound on relative overhead).
Full comparison against LevelDB's reference numbers lives in
[BENCHMARKS.md](docs/BENCHMARKS.md).

`go test ./internal/lsm -bench . -benchtime 2s -run '^$'`:

```
BenchmarkDBWrite-5                  7469 ns/op   14.46 MB/s
BenchmarkDBWriteSync-5           1120044 ns/op
BenchmarkDBReadHit-5                1605 ns/op
BenchmarkDBReadMiss-5               441.8 ns/op
BenchmarkDBConcurrentWrite-5        4172 ns/op   25.89 MB/s
BenchmarkDBConcurrentWriteSync-5  485953 ns/op
BenchmarkDBOverwriteChurn-5         9648 ns/op
```

`go run ./cmd/dbench -dir /tmp/dbench-data -keys 50000` (100 B values):

```
write:  129839 ops/s (12.4 MiB/s)   1 worker, unsynced
churn:  150929 ops/s                5 rounds × 50000 overwrites, 8 workers
write-sync (8 workers, group commit): 3432 durable ops/s, 4.01 records/fsync
read-hit:  p50 = 1.6 µs, p99 < 15 µs
read-miss: p50 = 350 ns (bloom-rejected, no block touched)
compaction: background — no stall on the write path; level sizes and
            invocation counts reported by `Stats()`
verify: all keys intact after compaction rounds
```

Progress against the v1 engine (inline compaction, per-write fsync):

| Metric | v1 (inline, per-writer) | v2 (background + group commit) |
|---|---|---|
| Single-thread write | 22,069 ops/s | 129,839 ops/s (5.9×) |
| Churn (overwrite) | 20,827 ops/s | 150,929 ops/s (7.2×) |
| Durable write, 8 workers | 854 ops/s | 3,432 ops/s (4.0×) |
| Records per fsync | 1.00 | 4.01 |
| Compaction | inline, stalls writers | background, throttled only at 2× trigger |

Observations:

- **Read latency is flat and lock-free**: the version snapshot is loaded with
  one atomic load; misses (bloom-rejected) are ~3.6× faster than hits because
  they never touch a block.
- **Group commit works**: 4.0 records per fsync at 8 concurrent durable
  writers; the batch cap (4096) and harness inter-arrival are the binding
  constraints, not the design.
- **Compaction no longer stalls writes**: churn throughput rose 7.2× once
  compaction moved off the write path; writers only block when L0 is 2× over
  trigger (LevelDB-style write stall).



### Known limitations (deliberate, staged)

1. Levels are recovered from filenames; a crash mid-compaction can leave
   orphan tables (reads stay correct via max-seq-wins; space is reclaimed on
   the next matching compaction). A MANIFEST with atomic level edits will
   replace this in Phase 2.2/2.3.
2. Scan iterators seek to the range start but then walk entries linearly
   (no per-level seek pinning / skiplist of LevelDB); fine at current
   levels' sizes, revisit with the block cache.
3. The WAL's 4 KiB userspace buffer means unsynced records that only reached
   the buffer are lost on `kill -9` — synced records are never lost. A
   `pwrite`-based (unbuffered) WAL would shrink that window to the kernel
   page cache only.
4. Block compression exists in the format (flate, LevelDB's 12.5% guard
   rule) but is off by default — flate CPU outweighs savings on random
   values; a snappy-class codec is queued.

## References

- O'Neil, Cheng, Gawlick, O'Neil — *The Log-Structured Merge-Tree (LSM-Tree)*, Acta Informatica, 1996.
- Alex Petrov — *Database Internals*, ch. 3 (LSM vs B-tree) & ch. 7.
- LevelDB design doc — index/filter/footer layout.
- RocksDB wiki — Leveled Compaction, WAL.
- Bloom (1970); Kirsch & Mitzenmacher (2006); Pugh (1990).
