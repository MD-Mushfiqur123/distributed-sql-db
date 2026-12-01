# ADR-0008: Composite indexes, incremental stats, outer joins, and leader-lease reads

Date: Phase 3.1
Status: accepted

## Context

After Phase 3 (ADR-0006) the SQL layer had single-column secondary indexes,
a cost-based access-path choice, and a TPC-B benchmark. Four gaps blocked
"real database" parity:

1. `CREATE INDEX` took exactly one column; composite indexes (the default
   shape in PostgreSQL/MySQL) were impossible.
2. Every DML **invalidated** the stats cache, so a statement planning right
   after a write re-scanned the whole table — `BenchmarkTPCBIndexedHistory`
   ran at 2.47 ms/op, 20× the write+read itself.
3. Only `INNER JOIN` parsed; no way to express "rows with no match".
4. Every linearizable read paid one quorum heartbeat round (ReadIndex),
   which read-heavy OLTP cannot afford.

## Decision

### 1. Composite indexes with name-based entries

Entry key becomes `x:<table>:<indexName>:<enc(v1)><enc(v2)>…<pk>` (index
**name**, not column list — names are unique per table, so two indexes can
share a column set). Each component encoding is order-preserving AND
self-delimiting (TEXT ends in a bare `0x00`, INT is fixed 8 bytes, BOOL is
1 byte), so lexicographic byte order is exactly value-tuple order — the
same trick RocksDB's prefix exporters rely on. Consequence: a composite
range scan is still one half-open `ScanLatest`, no merge logic.

Planning follows the **leftmost-prefix rule** (Selinger): only a contiguous
equality prefix folds deeper columns; a range conjunct composes with the
point prefix and stops. `findIndexFor` scores indexes by consumable
leftmost conjuncts (UNIQUE wins ties). Bounds are built by **concatenation
with the prefix, never global byte merge** — merging bounds across columns
corrupts the range (real bug during bring-up, pinned by
`TestCompositeIndexOrderingAndEquivalence`). When a range leaves the upper
side unbounded inside a point prefix, the scan uses a loose superset
(`hi = incrementBytes(prefix)`) and those conjuncts stay in the residual
filter: **bounds may over-scan, never under-scan**.

### 2. Incremental stats maintenance

`INSERT`/`DELETE` bump `Rows` on the cached `TableStats` in place (the
insert abort path un-bumps); `UPDATE` touches nothing (it moves no rows);
only schema changes still full-invalidate. Trade-off, documented rather
than hidden: NDV goes approximate between refreshes — exactly PostgreSQL's
position between `ANALYZE` runs. The alternative (rescan per DML) is
O(table) per statement forever.

### 3. LEFT/RIGHT JOIN in the existing operators

`hashJoinOp` / `nestedLoopJoinOp` gain a `kind` instead of a new operator
per join type: LEFT streams the left side and NULL-fills unmatched right
columns; RIGHT marks matched right rows and emits the leftovers NULL-filled
on the left after the left side drains. `FULL OUTER` needs both-sided
marking plus a third pass and is queued. Non-equi ON falls back to the
nested-loop operator, which handles all kinds.

### 4. Leader-lease reads (Raft §6.4, "ReadIndex with leases")

The leader renews `leaseUntil` each tick as
`contacts[⌊N/2⌋+1] + minElectionTO` over contact times sorted descending
(self = now). While `now < leaseUntil`, `ReadBarrier` returns
`readIndex = commitIndex` without any heartbeat round.

**Why that index, not "freshest majority":** a challenger needs a majority
EXCLUDING this node — ⌈N/2⌉−1 followers — and each follower's §9.6 pre-vote
gate refuses grants until `minElectionTO` after its last contact with us.
A challenger therefore recruits the ⌈N/2⌉−1 **stalest** followers, and the
earliest it can win is (freshest of those contacts) + `minElectionTO`.
Granting the lease to the freshest majority leaves a window where the old
leader serves reads while a new leader exists (real bug during bring-up,
caught by `TestReadIndexStaleLeaderServesNothing`).

Clock assumption is explicit: this deployment shares one in-memory clock
(skew = 0). A real cluster needs bounded-skew clocks and a lease period
below `minElectionTO`.

## Alternatives considered

- **Composite entries as separate keys per column** (a per-column index
  glued together): doubles write amplification, cannot answer
  `(v1, v2)` tuple ranges. Rejected.
- **Stats: always-correct invalidation + async refresh thread**: keeps NDV
  exact but adds a background re-scan storm after bulk loads; the
  bump-in-place scheme gets 52× with a documented approximation. A refresh
  trigger on schema change + restart (already present) bounds staleness.
- **Lease via expiry = now + fixed period**: simpler but unsound without
  the stalest-recruitable-follower analysis; the contact-based formula
  derives the bound from the pre-vote gate instead of asserting it.

## Consequences

- `BenchmarkTPCBIndexedHistory`: 2.47 ms → 48 µs/op (**52×**), no longer
  growing with table size; base `BenchmarkTPCB` unchanged (133 vs
  126 µs/op — within noise).
- Multi-column equality/range queries now use one IndexScan with a residual
  filter; `EXPLAIN` shows `IndexScan(t, idx) est=N` with `[left]`/`[right]`
  join tags.
- Lease reads skip the quorum round while a majority's contacts are fresh;
  losing quorum lapses the lease within `minElectionTO`, after which
  CheckQuorum strips leadership (~2 election timeouts) — pinned by
  `TestLeaseReadsSurviveFollowerLoss`.

## References

- Selinger et al., *Access Path Selection in a Relational DBMS* (1979) —
  leftmost-prefix composition for multi-column access paths
- Ongaro, *Consensus: Bridging Theory and Practice* (2014), §6.4 —
  ReadIndex reads and the lease variant
- RocksDB wiki — prefix iterators / prefix exporters
- PostgreSQL `ANALYZE` docs — approximate NDV between refreshes
