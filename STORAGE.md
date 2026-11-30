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

data block entry : u16 klen | key | u32 vlen | value | u64 seq
index entry      : u16 klen | first key | u64 offset | u32 size
filter block     : bloom envelope (k, bit-array)
footer (56 B)    : magic(8) version(4) count(8) maxSeq(8)
                   indexOff(8) indexLen(4) filterOff(8) filterLen(4) crc32(4)
```

- Blocks are cut at a ~4 KiB size threshold.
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
- Compaction currently runs inline under the write lock (see Known
  limitations).

## 2.1.5 Read path

```
Get(key)
  1. memtable        → hit: return (tombstone ⇒ absent)
  2. for each level L0..L6:
       key-range check (min/max of table)  → skip table
       bloom filter MayContain             → skip table
       index binary search → block scan    → candidate entry
  3. answer = candidate with the highest sequence number
```

The highest-seq-wins rule across levels (instead of first-level-wins) makes
reads robust to crash windows during compaction without a MANIFEST; under
normal operation both rules agree.

## 2.1.6 Write path

```
Put/Delete
  1. WAL append: [u32 len][u32 crc][type | varint klen | key | value]
     (fsync here when Options.Sync = true)
  2. memtable insert (in-place overwrite or tombstone)
  3. if memtable footprint ≥ MemTableBytes (1 MiB default):
       rotate WAL → write L0 SSTable (tmp → fsync → rename) →
       replace memtable (sequence counter carried over) →
       run leveled compaction
```

## 2.2 (early) WAL + crash recovery

- Record header: length + CRC32C; replay stops at the first torn or
  corrupted tail and the file is truncated, so a `kill -9` at any instant
  leaves a valid prefix.
- `Options.Sync = true` gives per-write fsync; `false` batches durability at
  flush/rotate/close (group commit is Phase 2.2.2).
- Recovery: load SSTables from filenames → floor sequence counter from table
  footers → replay WAL into a fresh memtable.
- Proof by test: `TestKill9SyncedZeroLoss` spawns a child process that writes
  300 fsync'd records and SIGKILLs itself; the parent reopens and verifies
  **zero data loss**. `TestKill9UnsyncedPrefix` verifies the unsynced variant
  always recovers a clean, consistent prefix.

## 2.1.7 Benchmark results

Machine: sandbox container, 5 vCPUs, page-cache-backed disk (no real fsync
latency — treat `WriteSync` as an upper bound on relative overhead).

`go test ./internal/lsm -bench . -benchtime 2s`:

```
BenchmarkDBWrite-5             57792   48417 ns/op   2.23 MB/s
BenchmarkDBWriteSync-5          2125 1188996 ns/op   0.09 MB/s
BenchmarkDBReadHit-5          1446514    1638 ns/op
BenchmarkDBReadMiss-5         5671856   466.1 ns/op
BenchmarkDBOverwriteChurn-5     42015  49186 ns/op
```

`go run ./cmd/dbench -dir /tmp/dbench-data -keys 50000` (100 B values):

```
write: 50000 ops in 2.266s → 22069 ops/s (2.1 MiB/s)
read-hit:  n=50000 mean=2.147µs p50=1.612µs p95=4.235µs p99=13.637µs
read-miss: n=10000 mean=634ns  p50=350ns  p95=1.62µs  p99=2.987µs
churn: 5 rounds × 50000 overwrites in 12.004s → 20827 ops/s
compaction: 14 invocations, read 103.4 MiB, written 74.0 MiB, cpu-time 703ms
verify: 50000 keys intact in 100ms
```

Observations:

- **Read latency is flat**: misses (bloom-rejected) are ~3.5× faster than
  hits because they never touch a block; p99 hit latency stays under 14 µs
  with ~6 MiB across levels.
- **Compaction cost**: ~703 ms of CPU moved 103 MiB for 5 overwrite rounds of
  5 MB of logical data — the classic leveled write amplification
  (~2×/round at these level sizes), paid inline.
- **Per-write fsync costs ~25× throughput** in this environment; group commit
  (Phase 2.2.2) is the planned fix.

### Known limitations (deliberate, staged)

1. Compaction and flush run inline under the write lock — write throughput
   reflects compaction stalls. Background compaction is queued for a later
   phase alongside group commit.
2. Levels are recovered from filenames; a crash mid-compaction can leave
   orphan tables (reads stay correct via max-seq-wins; space is reclaimed on
   the next matching compaction). A MANIFEST with atomic level edits will
   replace this in Phase 2.2/2.3.
3. Range scans (`Scan`) are not exposed yet; the merge iterator exists and
   will back them.

## References

- O'Neil, Cheng, Gawlick, O'Neil — *The Log-Structured Merge-Tree (LSM-Tree)*, Acta Informatica, 1996.
- Alex Petrov — *Database Internals*, ch. 3 (LSM vs B-tree) & ch. 7.
- LevelDB design doc — index/filter/footer layout.
- RocksDB wiki — Leveled Compaction, WAL.
- Bloom (1970); Kirsch & Mitzenmacher (2006); Pugh (1990).
