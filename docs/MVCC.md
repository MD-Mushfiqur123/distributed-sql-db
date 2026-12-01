# MVCC.md — Phase 2.3: MVCC + Transactions

Status: implemented (2.3.1–2.3.8). Package: `internal/mvcc`, layered on the
Phase 2.1/2.2 LSM engine.

References: Berenson et al. (1995) *A Critique of ANSI SQL Isolation Levels*;
Cahill et al., *Serializable Snapshot Isolation in PostgreSQL*; PostgreSQL
MVCC internals; Database Internals (Petrov), MVCC chapter; TiKV/TiDB
timestamp-encoded keys.

## 2.3.1 Multi-version storage — version chains in the KV layer

Following TiKV/TiDB, commit timestamps are encoded **into the keys**, so the
LSM engine stores version chains without any schema change:

```
stored key = escape(user key) || 0x00 0x00 || be8(^ts)
stored val = 0x01 || value            (put)
           | 0x02                     (delete marker)
```

- `^ts` (bitwise NOT, big-endian) makes ascending byte order = newest
  version first within one key; all versions of a key form one contiguous
  range.
- `escape` rewrites each `0x00` in the user key to `0x00 0xFF`, so the
  `0x00 0x00` terminator cannot occur inside a key — prefix ranges are
  collision-free (tested with embedded-NUL keys).
- A snapshot read at ts `S` = walk the key's version range, take the first
  version with `ts <= S`; a delete marker ends the walk as "absent".

The commit clock (`ts`), per-key `lastCommitTs`, and active-snapshot
refcounts are rebuilt at `Open` by one scan of the version chains.

## 2.3.2 Snapshot isolation

`Begin(Snapshot)` pins `start = latest commit ts` and registers it in the
active-snapshot table (refcounted — that's what GC must respect). Reads
resolve against the pinned ts forever, so **non-repeatable reads and phantom
reads are impossible**. Reads see the txn's own buffered writes first
(read-your-writes).

## 2.3.3 Transaction lifecycle

```
txn := db.Begin(iso)     // pins snapshot (except ReadCommitted)
txn.Get / txn.Put / txn.Delete   // writes buffered, invisible to others
err := txn.Commit()      // validate → publish atomically, or
txn.Rollback()           // discard
```

Commit publishes **all** buffered writes under one MVCC lock with **one
shared commit timestamp** — readers see all keys or none (single-node
atomicity; distributed atomicity is Phase 2.6/2.5 territory). Writes go
through the LSM write path, so they inherit WAL + group commit durability.

## 2.3.4 Conflict detection

| Level | Mechanism | Result |
|---|---|---|
| ReadCommitted | none | newest committed value per read |
| Snapshot | write-write, first-committer-wins: `lastCommitTs[k] > start` ⇒ abort | prevents lost updates; **write skew possible** (by design) |
| Serializable | Snapshot + **read-set** check: any read key committed after start ⇒ abort | simplified SSI (Cahill-style); prevents write skew + lost updates |

`Commit` returns `ErrConflict` (wrapping detail); clients retry.

## 2.3.5 Old-version garbage collection

`db.GC()` computes `minActiveTS` (oldest active snapshot; the latest commit
ts when no txn is running) and keeps, per key: the newest version ≤
`minActiveTS` (what old readers resolve to) plus everything above it;
everything else is tombstone-deleted through the LSM, so space reclaims via
normal compaction. `TestGCKeepsReadableVersions` proves: old snapshots keep
reading a consistent value, new snapshots see the newest, data survives
reopen, GC'd versions are gone.

## 2.3.6 Isolation-level demo (test-proven)

| Anomaly | ReadCommitted | Snapshot | Serializable |
|---|---|---|---|
| Dirty read | impossible (`TestBasicLifecycle`: uncommitted write invisible) | impossible | impossible |
| Non-repeatable read | **observed** (`TestReadCommittedNonRepeatableRead` reads v1 then v2) | **prevented** (`TestSnapshotIsolation` still reads v1) | prevented |
| Lost update | possible | **prevented** by first-committer-wins (`TestWriteWriteConflict`, `TestLostUpdateSerializablePrevents`) | prevented |
| Write skew | possible | **allowed** (`TestWriteSkewSnapshotAllowsSerializablePrevents`) | **prevented** (read-set abort) |

This matches the matrix in Berenson et al. (1995): our ReadCommitted sits
below Read Committed's full guarantee (no SSI semantics claimed beyond the
demo), Snapshot = ANSI snapshot isolation, Serializable = SSI-lite.

## 2.3.7 Concurrent transaction test suite

`go test ./internal/mvcc -race`:

- `TestConcurrentSerializableIncrements` — 8 goroutines × 25 increments of
  one counter with retry-on-conflict: final value is exactly **200** (zero
  lost updates under SSI).
- `TestConcurrentMixedWorkload` — 6 writers + 2 snapshot readers over a
  small memtable (flushes + compaction active), `-race` clean.
- Conflict-path unit tests for write-write, write skew (both outcomes), and
  lost update (both levels).

## Known limitations (deliberate, staged)

1. **Commit atomicity is single-node only**: the shared-ts write loop is
   atomic in-process, but a crash mid-commit can persist a prefix of the
   write set (no write-ahead txn record yet). Phase 2.5 (Raft) makes the
   log itself the transaction record; Phase 2.6 adds 2PC for cross-node.
2. Serializable uses read-set + first-committer-wins, not full SSI with
   SIREAD locks / in-memory conflict graphs — no detection of rw-antidependency
   *cycles*, only direct read-set conflicts.
3. Transactions buffer their whole write set in memory (no spill), and
   point reads only — no transactional range scans yet (the LSM merge
   iterator supports them; exposing a snapshot-bounded scan is queued).
4. `lastCommitTs` is rebuilt at open; it is authoritative only for keys
   written through this store.

## Test report — recovery bug found and fixed during this phase

First run of the reopen test failed: **the commit clock was not recovered**
— after reopen `ts = 0`, so new snapshots (start=0) saw nothing
(`value must survive reopen after GC, got ""`). Root cause: ts and
`lastCommitTs` lived only in memory. Fix: `Open` now rebuilds both from the
version chains (`db.recover()`), verified by `TestGCKeepsReadableVersions`
and every concurrent test.
