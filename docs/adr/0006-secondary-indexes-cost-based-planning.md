# ADR-0006: Secondary indexes with cost-based access-path selection

Status: accepted
Phase: 3 (SQL layer expansion)
Supersedes: none; extends ADR-0003 (Volcano execution, which deferred
cost-based optimization)

## Context

Phase 2.4 shipped a heuristic planner: every predicate was evaluated by a
full table scan inside the scan operator. For OLTP shapes (`WHERE pk = x`,
`WHERE col = x` on a big table) the scan cost dominates the query by
orders of magnitude, and no secondary access path existed at all.

## Decision

**1. Single-column secondary indexes stored as regular KV entries in the
same LSM tree, not a separate structure.**

```
entry key:  x:<table>:<col>:<encodedValue><pkString(pk)>
entry val:  pkString(pk)
```

Rationale: the engine already provides ordered range scans, MVCC
consistency, and crash safety for arbitrary keys; index entries get all of
it for free (LevelDB stores its own metadata the same way). A dedicated
index structure would need its own WAL/flush/compaction story for zero
gain at this scale.

The PK is appended to the key (not stored key-only) because two rows may
share a column value in a non-unique index — key-colliding entries would
silently overwrite each other (this exact bug was caught by tests during
bring-up: `dept = 1` matched 2 rows, the index returned the last one).
The PK is duplicated in the value because `pkString` is variable-length
and may contain `:`/`0x00`; value-only PK makes entry parsing total.

**2. Order-preserving value encoding** so every comparison/range predicate
is one half-open range scan:

- INT: 8-byte big-endian of `v ^ 1<<63` (sign flip — LevelDB/RocksDB's
  integer key trick);
- TEXT: `0x00 → 0x00 0xFF` escaping + bare-`0x00` terminator (a
  length-prefix encoding was tried and rejected: it compares lengths
  first, so `"bob" < "e"` encoded in the wrong order — a real bug caught
  by the `TestIndexTextAndBoolScans` range test);
- BOOL: one byte.

**3. Scan bounds are escaped with `mvcc.EscapeKey`.** The MVCC layer
stores keys `0x00-escaped`; unescaped bounds silently excluded every
entry containing a `0x00` byte (the second bring-up bug, now pinned by
`TestIndexRangeScanIntegerOrdering` negative-integer cases).

**4. Cost-based choice between PointGet / IndexScan / SeqScan.**

- `pk = lit` → `PointGet` (one `GetLatest`); also applied to UPDATE/DELETE
  row resolution.
- Otherwise `IndexScan` iff `idxEst * 4 <= tableRows`, where `idxEst` is
  the exact entry count in the extracted range. The 4× factor models the
  per-entry point-lookup overhead vs. sequential scan — the classic
  "index only pays below ~25% selectivity" rule of thumb (Selinger 1979
  lineage). A calibrated I/O cost model is future work; the threshold is
  honest about being a heuristic.
- Range conjuncts on the indexed column are folded into one tight
  `[lo, hi)`; the remaining AND-chain conjuncts stay as a residual filter.

**5. Statistics**: `TableStats{Rows, NDV}` per table, computed by full
scan on first use, invalidated (not incrementally maintained) by DML.
Invalidation is always-correct; maintenance is queued. Selectivity
estimates follow the textbook set (1/NDV equality, 1/3 ranges, multiply
AND, inclusion-exclusion OR, complement NOT).

## Alternatives considered

- **Clustered secondary indexes** (InnoDB-style, row data in the leaf):
  rejected — duplicates row storage and makes every index a write
  amplifier; non-clustered (MyISAM/LevelDB-style) fits the KV store.
- **Prefix-compression of index keys**: deferred; entries are small.
- **Exact cost model with I/O constants** (Selinger-style): deferred
  until page-level I/O accounting exists in the LSM layer.

## Consequences

- Point equality and short range scans on indexed columns no longer read
  the whole table; TPC-B-style workloads dropped from 6.81 ms to 126 µs
  per transaction once `pk = lit` point lookups stopped scanning.
- Every DML pays index maintenance (one entry write per indexed column);
  UNIQUE checks cost one tiny range scan per indexed column.
- `EXPLAIN` now names the access path and exact cardinality, making plan
  choices inspectable.

## References

- Selinger et al., "Access Path Selection in a Relational Database
  Management System" (1979)
- O'Neil et al., "The Log-Structured Merge-Tree" (1996)
- PostgreSQL `CREATE INDEX` / planner cost documentation
