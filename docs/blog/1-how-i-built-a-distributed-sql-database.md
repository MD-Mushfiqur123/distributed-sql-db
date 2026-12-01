# How I built a distributed SQL database from scratch in Go

*Flagship ২ — part 1: storage, transactions, and the SQL layer.*

Everyone uses databases; almost nobody has built one. I spent this project
building the whole stack from an empty directory: a distributed SQL
database in Go — standard library only, no RocksDB embedded inside, no
etcd doing my consensus. This post is the bottom half of the stack: storage,
recovery, transactions, and query execution.

## The storage engine is a lie you keep on disk

An LSM tree is a beautiful scam: convince yourself that random writes are
appends, and pay later. Writes go to an in-memory skiplist (the memtable)
plus a write-ahead log. When the memtable fills, you freeze it into an
immutable sorted file — an SSTable — and a background compactor keeps
merging those files so reads don't drown in them.

The details that make it *real*:

- **Bloom filters** per SSTable: a point lookup must not touch every file.
  Ours skip the misses entirely (~1.4 µs filtered miss vs ~2.8 µs hit).
- **Tombstones**: deletes are markers; compaction is where they die — but
  only when no older version survives below. Get this wrong and deleted
  rows resurrect. Ours did, once.
- **The flush crash window**: naive flush = "rotate WAL, write SSTable,
  delete WAL". Kill the process between rotate and delete and your data
  exists nowhere. The fix: retain the rotated WAL segment until the SSTable
  is durably renamed. Our kill -9 test found exactly this window.

The crash test is my favorite artifact: a child process writes 300 fsync'd
records and SIGKILLs itself; the parent reopens the directory and asserts
zero loss. It's not a simulation — it's `syscall.Kill` with a body count of
zero.

## MVCC: versions all the way down

On top of the LSM I added multi-version concurrency control: every key's
versions form a chain under timestamps. A transaction reads from a snapshot
(its begin timestamp), writers detect write-write conflicts. The beautiful
part is how MVCC and LSM agree: a version chain is just LSM entries with
ts-encoded keys. The ugly part is garbage collection — old versions are
insurance policies, and you must eventually stop paying their premium. GC
runs off a watermark of the oldest live snapshot.

Isolation levels became a demo: read committed (latest committed), snapshot
(no phantom reads of uncommitted data), serializable (SSI-style conflict
detection on top). The ANSI critique paper (Berenson et al. 1995) reads like
a bug tracker once you've built this.

## SQL: 90% parsing, 10% terror

The SQL subset — SELECT/INSERT/UPDATE/DELETE, JOIN, GROUP BY, HAVING,
ORDER BY, LIMIT — is the classic three-stage pipeline: parser → planner →
Volcano executor. The planner is heuristic (Selinger-style cost estimation
is on the roadmap): push predicates down, turn equi-joins into hash joins
with the smaller table as build side, aggregate with hash tables.

Three-valued NULL logic deserves its own rant. `x = NULL` filters
everything out; `IS NULL` is the only way in. `COUNT(col)` skips NULLs;
`COUNT(*)` doesn't. Every one of these is a test in our suite because every
one of them was a bug.

## Numbers or it didn't happen

Against LevelDB/RocksDB/Pebble as reference points (docs/BENCHMARKS.md):
~7.4 µs single-writer writes (14.7 MB/s), ~1.1 ms per durable write with
fsync, group commit lifting that to 4 records/fsync under concurrency,
bloom-filtered misses cheaper than hits. Not record-breaking — honest.

## What's next

Part 2 covers the distributed half: Raft from scratch, network partitions
that split brains, 2PC across shards, and a Jepsen-style nemesis test that
found a real anomaly in my own commit protocol.
