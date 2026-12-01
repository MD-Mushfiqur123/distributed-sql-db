# WAL + Crash Recovery (Phase 2.2)

The write-ahead log guarantees that every acknowledged write survives a
crash. Design details and benchmark context also live in
[STORAGE.md](../STORAGE.md); this is the dedicated chapter (ARIES and SQLite
WAL influences are listed at the end).

## Record format (2.2.1)

Append-only segments; the active segment is `wal.log`, rotated segments are
retained as `wal.log.N.flushed` until the covering SSTable is durably
renamed.

```
+----------+--------+---------+---------+
| len (u32)| crc32c | payload | padding |
+----------+--------+---------+---------+
```

- **CRC32C per record** in the header; replay validates every record.
- Replay stops at the first torn or corrupted tail and truncates the file —
  a `kill -9` at any instant leaves a valid prefix (torn-write recovery).
- The WAL keeps a 4 KiB userspace buffer; records reach the kernel on
  flush/fsync/rotate. Unsynced records beyond what reached the kernel are
  lost *by design*; synced records are never lost.

## fsync policy (2.2.2): group commit

`Options.Sync = true` turns on durable writes. A **single writer goroutine**
owns the WAL and coalesces concurrent fsyncs: writers enqueue, the writer
fsyncs once per batch, and every waiter in the batch is released together.
Measured **4.0 records per fsync** under 8 concurrent durable writers
(batch cap 4096), lifting durable throughput **3.8×** (854 → 3,244 ops/s in
dbench). Per-write fsync remains available for workloads that need it.

## Crash recovery (2.2.3)

On open:

1. replay retained `wal.log.N.flushed` segments (oldest first),
2. replay the active `wal.log` (stop + truncate at torn tail),
3. load SSTables from filenames, floor the sequence counter from table
   footers,
4. replay WAL entries into a fresh memtable.

The **flush crash window** is closed: rotation retains (never deletes) the
old segment until the covering L0 SSTable is durably renamed, so a kill
between rotation and rename recovers every synced record.

## Recovery test report (2.2.4)

All tests are in `internal/lsm` and pass under `go test -race ./...`.

| Test | Scenario | Result |
|---|---|---|
| `TestKill9SyncedZeroLoss` | child process writes 300 fsync'd records, SIGKILLs itself; parent reopens | **zero data loss** |
| `TestKill9UnsyncedPrefix` | same, without fsync | always recovers a clean, consistent prefix |
| `TestRecoveryFromFlushedSegment` | kill between rotation and SSTable rename | every synced record recovered |
| `TestConcurrentWritersGroupCommit` | 8 × 150 durable writers, reopen verify | all acknowledged writes present |
| `TestGroupCommitBatching` | fsync counter under load | fsyncs ≪ writes (batching asserted) |
| `TestThrottleBackpressure` | write flood | L0 stays ≤ 2× trigger (write stall) |

## References

- Mohan et al. (1992), *ARIES* (recovery principles; we use the WAL-prefix
  subset, not full ARIES)
- SQLite WAL documentation (checkpoint/rotation interplay)
- Petrov, *Database Internals*, WAL chapter
