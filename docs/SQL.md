# SQL Layer (Phase 2.4) — Parser → Planner → Executor

The SQL layer turns text into rows through the classic three stages: a
hand-written **lexer + recursive-descent parser** producing an AST, a
**heuristic planner** compiling the AST into a tree of physical operators,
and a **Volcano-style executor** (Graefe, 1994) that pulls rows through that
tree. It sits directly on the MVCC store (Phase 2.3), which in turn sits on
the LSM engine (Phase 2.1).

```
SQL text ──lexer/parser──▶ AST ──planSelect──▶ operator tree ──Next()──▶ rows
                                              (SeqScan | HashJoin | Sort |
                                               HashAggregate | Filter |
                                               Project | Limit)
```

## 2.4.1 SQL subset

| Statement | Forms supported |
|---|---|
| `SELECT` | projection (`*`, expr, `AS`), `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY … ASC/DESC`, `LIMIT`, `[LEFT \| RIGHT \| FULL [OUTER] \| INNER] JOIN … ON`, uncorrelated subqueries (`(SELECT …)`, `[NOT] IN`, `[NOT] EXISTS`) |
| `INSERT` | multi-row literal values, `INSERT INTO t SELECT …` |
| `ANALYZE [TABLE] t` | force a full statistics refresh (bounds NDV drift) |
| `UPDATE` | `SET col = expr` with expression RHS (including `salary = salary + 10`) |
| `DELETE` | with `WHERE` |
| `CREATE/DROP TABLE` | types `INT`, `TEXT`, `BOOL`; exactly one `PRIMARY KEY` |
| `CREATE [UNIQUE] INDEX name ON t(c1, c2, …)` / `DROP INDEX name ON t` | composite secondary indexes, backfilled on create |

Expressions: `AND/OR/NOT`, `= != <> < > <= >=`, `+ - * /`, `IS [NOT] NULL`,
unary minus, literals (`INT`, string, `TRUE/FALSE`, `NULL`), aggregates
`COUNT/SUM/MIN/MAX/AVG` (`COUNT(*)` included). Qualification (`emp.name`)
and table aliases are supported everywhere.

Semantics that were deliberately matched to real SQL:

- **Three-valued logic (Kleene)**: `v = NULL` evaluates to UNKNOWN and the
  row is filtered out (never matches); only `IS NULL` tests NULL-ness;
  `UNKNOWN AND FALSE = FALSE`, `UNKNOWN OR TRUE = TRUE`, `NOT UNKNOWN =
  UNKNOWN` — `AND`/`OR`/`NOT` follow the SQL truth tables, not boolean
  errors.
- `COUNT(col)` skips NULLs; `SUM/AVG/MIN/MAX` ignore NULLs; `AVG` of an
  empty group is NULL; **a global aggregate over an empty input returns one
  row** (`SELECT COUNT(*) FROM empty` → `0`).
- `GROUP BY` treats NULL as its own group.
- Ambiguous unqualified columns (same name in two joined tables) are an
  error — the query must qualify.
- Updating a `PRIMARY KEY` moves the row (delete + put), never duplicates.

## 2.4.2 Parser → AST

`lexer.go` tokenizes identifiers/keywords, numbers, strings, symbols. The
recursive-descent parser in `parser.go` mirrors the precedence ladder:

```
parseExpr (AND/OR, lowest) → parseCmp (comparisons, IS NULL) →
parseArith (+ - * /) → parseOperand (literal | colref | agg | parens)
```

The parser also tags each `JOIN` with `Equi`/`OnCols` when its `ON` is a
single `col = col` condition — the planner's hint for hash-join eligibility.

## 2.4.3 Logical plan

This planner folds the logical and physical stages: `SelectStmt` maps
directly onto relational algebra (scan → join → filter → aggregate → sort →
project → limit) realized as concrete operators. A separate logical-plan
node type would only matter once we enumerate alternative plans; see
ADR-0003 for the boundary.

## 2.4.4 Physical operators (`exec.go`)

| Operator | Notes |
|---|---|
| `SeqScan` | materializes the table range from the KV layer at `Open`, applies the pushed-down filter |
| `HashJoin` | build side = new table (fully materialized hash map), probe side = the pipelined left subtree; used whenever `ON` is a single equi-condition |
| `NestedLoopJoin` | general inner join for non-equi conditions (`ON a.x < b.y`) |
| `Filter` | residual predicates that could not be pushed into a scan |
| `HashAggregate` | one pass, per-group `aggState`; deterministic group order (insertion order) |
| `Sort` | precomputes key tuples once per row, then stable-sorts (multi-key, `DESC` supported) |
| `Project` | evaluates select items; for grouped plans reads the aggregate output row |
| `Limit` | stops pulling from its child once the quota is reached (early termination propagates down the volcano tree) |

## 2.4.5 Optimizer decisions

1. **Predicate pushdown**: a single-table `WHERE` is evaluated inside the
   scan, not as a separate `Filter` node.
2. **Point-lookup fast path**: `WHERE pk = lit` (either literal order)
   compiles to a `PointGet` operator — one `GetLatest` on the row key, no
   scan at all. The same detection routes `UPDATE`/`DELETE ... WHERE
   pk = lit` through a single row lookup (`rowsForMutation`).
3. **Cost-based access path selection** (Phase 3): the planner compares the
   index range cardinality against the full table cardinality and picks
   `IndexScan` when the index touches no more than ~25% of the table
   (`idxEst*4 <= rows`), the classic rule of thumb that models the
   per-entry point-lookup overhead. See "Secondary indexes" below and
   ADR-0006.
4. **Join algorithm selection**: equi-`ON` → `HashJoin` (build the smaller
   conceptual side, the newly joined table); otherwise `NestedLoopJoin`.
   Build-side swapping by estimated cardinality is future work.
5. **Aggregate placement**: grouping happens before sort/projection;
   `HAVING` filters aggregate output rows.
6. Column resolution and validation (unknown/ambiguous columns, non-GROUP-BY
   columns outside aggregates, invalid `SELECT *` with grouping) happen at
   plan time — errors never surface mid-execution.

### Table statistics + selectivity (`stats.go`)

`TableStats{Rows, NDV[col]}` is computed by a full scan on first use, then
maintained **incrementally**: `INSERT` bumps `Rows` in place (+n on the
cached object, including the abort path), `DELETE` subtracts, and `UPDATE`
touches nothing (it moves no rows). A bump keeps the cached object —
planning between DML statements costs zero extra scans. The trade-off is
that NDV goes **approximate between refreshes**: adding a brand-new `dept`
value does not grow `NDV[dept]` until something recomputes (the next
schema change, engine restart, or an explicit `ANALYZE [TABLE] t`) — the
same approximation PostgreSQL accepts between `ANALYZE` runs, and much
cheaper than rescanning a growing table on every plan. Selectivity is
estimated from cached NDV — the textbook heuristic set:

| predicate | selectivity |
|---|---|
| `col = lit` | `1 / NDV(col)` |
| `col != lit` | `1 - 1/NDV(col)` |
| range (`< <= > >=`) | `1/3` |
| `AND` | multiply |
| `OR` | add with overlap correction: `s1 + s2 - s1*s2` |
| `NOT` | complement |
| no signal | `1/3` (`defaultSel`) |

`estimateRows` = `Rows * selectivity`; the estimate annotates `SeqScan`
plans (`est=N`) and drives the IndexScan-vs-SeqScan choice.

Lock order note: `Engine.mu` is always taken before `statsCache.mu`, never
the reverse — the stats cache never calls back into the engine while
holding its mutex.

## Secondary indexes (Phase 3)

Storage layout (see `index.go`):

```
entry key:  x:<table>:<indexName>:<enc(v1)><enc(v2)>…<pkString(pk)>
entry val:  pkString(pk)
```

The prefix is the **index name**, not the column list: names are unique per
table (enforced at create time), which makes entries for different indexes
on the same columns disjoint and lets two indexes share a column set.

- The PK is appended to the **key** so rows sharing a column value (legal
  for a non-unique index) never overwrite each other's entry; it is
  duplicated in the **value** so a scanned entry needs zero key parsing
  (`pkString` may contain `:`/`0x00`, making key-splitting ambiguous).
- **Order-preserving value encoding** turns any comparison into one
  half-open range scan:
  - `INT`: 8-byte big-endian of `v ^ 1<<63` (the LevelDB/RocksDB sign-flip
    trick, so `-5 < 9 < 10` in byte order);
  - `TEXT`: raw bytes with `0x00 → 0x00 0xFF`, terminated by a bare `0x00`
    (terminator below every byte ⇒ `"ab" < "abc" < "abz"` and `"bob" < "e"`);
  - `BOOL`: one byte `0x00`/`0x01`.
- **Composite indexes** concatenate the per-column encodings. Every
  component is order-preserving AND self-delimiting (TEXT ends in a bare
  `0x00`, INT is fixed 8 bytes, BOOL is 1 byte), so lexicographic byte
  order is exactly `(v1, v2, …)` tuple order — the trick RocksDB's prefix
  exporters rely on. A NULL in **any** tuple column leaves the row out of
  that index entirely.
- The **leftmost-prefix rule** decides which conjuncts enter the bounds:
  only a contiguous equality prefix of the index's columns keeps folding
  deeper columns; a range conjunct (`< <= > >=`) composes with the point
  prefix and stops the fold. Bounds are built by **concatenation, never
  global merge** — merging `salary >= 40` bounds with a `dept = 2` point
  prefix byte-wise would corrupt the range (a real bug during bring-up;
  `TestCompositeIndexOrderingAndEquivalence` pins it). When a range leaves
  the upper side unbounded inside a point prefix, the scan becomes a loose
  superset (`hi = incrementBytes(prefix)`) and that column's conjuncts
  stay in the residual filter — bounds may over-scan, never under-scan.
- `NULL` is never indexed (NULL satisfies no comparison — "IS NULL is not
  in the index").
- `boundsFor` converts `col <op> lit` into a half-open `[lo, hi)` range with
  the exclusivity baked in via the prefix-successor; `extractIndexBounds`
  folds **every usable conjunct of the AND-chain** on that column into one
  tight range, leaving the rest as a residual filter evaluated per row.
- The MVCC layer escapes stored keys (`0x00 → 0x00 0xFF`), so all scan
  bounds are escaped with `mvcc.EscapeKey` before touching the store —
  raw bounds silently miss every entry containing a `0x00` byte (this was
  a real bug during bring-up; the index tests pin it).
- **UNIQUE** is enforced at insert, update, and backfill time by scanning
  the one-value range and comparing PKs (our own entries don't count).
- `CREATE INDEX` backfills from a full table scan; `DROP INDEX` and
  `DROP TABLE` delete all entries; `UPDATE` maintains entries including
  PK moves; `DELETE` removes entries before the row delete so nothing
  dangles.

`findIndexFor` scores every index of the table by how many leftmost
conjuncts it can consume (a UNIQUE index wins ties) so that
`i_emp_dept_sal ON emp(dept, salary)` wins for `WHERE dept = 2 AND
salary = 1120` but is skipped for a bare `WHERE salary = 1120` (second
column, no leftmost equality prefix → SeqScan + Filter).

`EXPLAIN` shows the chosen path with exact cardinality:

```
-> Project(name)
   -> IndexScan(emp, i_emp_dept) est=7
```

and a bare PK equality never scans:

```
-> Project(name)
   -> PointGet(emp, 12)
```


## Outer joins

`LEFT [OUTER] JOIN`, `RIGHT [OUTER] JOIN`, `FULL [OUTER] JOIN`, and
`INNER JOIN` share the two physical operators (hash join for equi-ON,
nested loop otherwise), each carrying a `kind`:

- **LEFT**: stream the left side; a left row with no probe hit emits
  `left + NULL` for every right column.
- **RIGHT**: mark each matched right row; after the left side is exhausted,
  emit `NULL + right` for every unmarked row (the nested-loop variant uses
  a re-scan cursor for the leftovers).
- **FULL**: both at once — unmatched left rows NULL-fill while streaming,
  then unmarked right rows emit with a NULL left prefix.

`EXPLAIN` tags the kind — `HashJoin[left](...)`, `NestedLoopJoin[full](...)`.

## Subqueries

Uncorrelated subqueries are supported in top-level `WHERE`, `HAVING`,
projection items, `UPDATE SET`, `INSERT VALUES`, and `IN` predicates —
three forms:

- **Scalar**: `salary = (SELECT MAX(salary) FROM emp)` — exactly one
  column, at most one row; zero rows yields `NULL` (the standard's
  scalar-subquery-empty rule), more than one row is an error.
- **Membership**: `dept IN (SELECT id FROM dept WHERE …)` and the literal
  list form `dept IN (1, 2)`; postfix `NOT IN` (and leading `NOT`) use the
  three-valued membership rule: any match is TRUE, otherwise a NULL in the
  list (or a NULL probe) yields UNKNOWN — so `x NOT IN (1, NULL)` filters
  everything, exactly as PostgreSQL does.
- **Existence**: `[NOT] EXISTS (SELECT …)` — folds to a boolean.

**Execution model (the important part):** an uncorrelated subquery has a
fixed value for the whole statement, so it is executed ONCE at plan time
and the expression tree is rewritten with the materialized literal / value
list (`subquery.go` `foldSubqueries`). A filter therefore never re-runs a
subquery per row — the dependent-join trap that makes naive nested-loop
subquery execution O(n²) and that Neumann & Kemper's unnesting paper
(BTW 2015) is about. Folding runs before the planner lock is taken (the
subqueries themselves plan under `RLock`; nesting it would risk a
deadlock against queued writers). Correlated subqueries ARE supported in the top-level `AND` positions of
`WHERE` as `[NOT] EXISTS` and `[NOT] IN (SELECT …)` — they are rewritten
into hash semi/anti joins at plan time (see the next section). Everything
else correlated (scalar subqueries, correlations inside `OR` or
expressions, nested subqueries) fails with a clean, explicit error, never
a wrong answer.

## Correlated subqueries: semi/anti-join unnesting

`decorrelate.go` implements the top-level AND subset of Neumann & Kemper's
unnesting (BTW 2015, §2's dependent-join unit): a correlated predicate in
`WHERE` is lifted OUT of the expression tree and planned as a hash join,
so the subquery's table is scanned once and probed — never re-run per
outer row:

```
WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.amt > 30)
→  SemiJoin(c.id = ord.cust) [Filter(o.amt > 30)]

WHERE c.id NOT IN (SELECT o.cust FROM ord o WHERE o.amt > 30)
→  AntiJoin(c.id = ord.cust) [Filter(o.amt > 30)] [NOT IN]
```

- **Build side**: the subquery's table, scanned once with its residual
  (non-correlation) filters; the key is the tuple of correlation columns.
- **Probe side**: the outer plan; each row probes the hash table with its
  correlation tuple and is emitted at most once — SEMI semantics, so a
  probe matching 10 build rows is not duplicated.
- **Three-valued logic is preserved**: `NOT IN` is not `NOT EXISTS` — a
  NULL in the subquery's value column makes `x NOT IN (…)` UNKNOWN for
  every row (empty result), and a NULL probe never matches either way;
  `NOT EXISTS` is two-valued and simply never matches NULLs. The operator
  carries a `notIn` flag to keep the two apart
  (`TestCorrelatedNotInNullSemantics` pins all three cases).
- **Correlation shapes**: any number of `col = col` equalities (multi-key
  correlation tuples work), unqualified outer references (inner scope
  shadows outer, standard nested resolution), plus arbitrary literal
  filters inside the subquery.
- **Detection before folding**: `foldSubqueriesScope` checks whether a
  subquery references an outer table alias (`isCorrelatedSub`, schemas
  read under a short `RLock` since folding runs lock-free) and skips
  folding correlated ones, leaving them for the planner's `decorrelate`
  pass. Uncorrelated subqueries fold exactly as before.
- **Rejected shapes** (explicit errors, never silent mis-execution):
  scalar correlated subqueries, correlations inside `OR` or non-equi
  expressions, subqueries with GROUP BY/HAVING/ORDER BY/LIMIT/JOINs, and
  nested subqueries inside a correlated one.

Semi/anti joins compose with everything downstream: residual WHERE
conjuncts, further joins, GROUP BY, ORDER BY, and LIMIT all sit on top of
the semi-join output unchanged (semi joins add no columns).

## IN-list index seeks

`col IN (v1, …, vk)` is planned as the union of k point ranges over the
index keyspace (`inlist.go`) — the N-argument generalization of the
equality seek (Oracle's INLIST ITERATOR, PostgreSQL's `= ANY`):

```
-> Project(v)
   -> IndexUnion(t, i_t_g) [2 seeks] est=20 [Filter(g IN (3, 7))]

-> Project(name)
   -> PointUnion(emp, 3 keys) [Filter(id IN (10, 12, 99))]
```

- `IndexUnion` runs one half-open range scan per value; the ranges are
  disjoint (each covers exactly one encoded value), so results concatenate
  without dedup.
- `PointUnion` is the PK version: k `GetLatest` calls, never a table scan
  (the multi-key extension of the `PointGet` fast path).
- The **full WHERE stays as the residual filter** — bounds may over-scan,
  never under-scan (the same invariant as `extractIndexBounds`), and the
  residual re-derives SQL's three-valued `IN` semantics for NULLs and
  applies any other conjuncts. Values are coerced to the column type,
  deduplicated, NULLs dropped (no NULL entries exist to seek), and the
  cheapest index wins (exact per-point cardinality summed).
- The usual ~25% selectivity guard applies (`est*4 ≤ rows`); `NOT IN` has
  no representable range and never takes the seek path.
- **Mutations share both paths**: `UPDATE … WHERE pk IN (…)` and indexed
  IN-lists route through `rowsForMutation` (pinned via
  `mutationIndexScans` in `TestInListMutationPaths`).

## Mutation access paths

`UPDATE`/`DELETE` choose their row source on the same cost model as
`SELECT` (catalog.go `rowsForMutation`):

1. `pk = lit` → one `GetLatest` point lookup (the TPC-B hot path);
2. `pk IN (…)` → one `GetLatest` per value (`PointUnion` semantics);
3. an indexed IN-list (`col IN (…)` on an index's first column, ≤ ~25% of
   the table) → one index range scan per value;
4. a secondary index whose range touches ≤ ~25% of the table → the same
   `IndexScan` machinery SELECT uses (composite leftmost-prefix bounds
   included), residual filter applied per row;
5. otherwise a filtered table scan.

Mutations never pay a full scan just because they mutate — the
`TestMutationUsesSecondaryIndex` pins both the routing (via the
`mutationIndexScans` counter) and the results.

## INSERT … SELECT

`INSERT INTO t (cols) SELECT …` runs the SELECT through the full planner
(indexes, joins, aggregates all apply), then feeds the rows through the
same coercion + constraint path as literal inserts. Column-count mismatch
(`produces 3 columns for 2 targets`), PK collisions mid-flight, and UNIQUE
violations abort the statement; the stats bump is rolled back on abort so
the cached counters never drift. A statement copying a table into itself
(`INSERT INTO t SELECT * FROM t`) is legal — rows are materialized before
the first insert.

## 2.4.6 Volcano executor

Every operator implements `Open/Next/Close`. Rows flow by pull: the root
asks its child for one row at a time, so `LIMIT` short-circuits scans
without materializing the whole table — except where operators are blocking
by nature (`HashJoin` build, `HashAggregate`, `Sort`).

## 2.4.7 Vectorized executor

Not implemented (planned v2). The operator interface isolates the change:
replacing `Next() (Row, error)` with `NextBatch() ([]Row, error)` per
operator is mechanical once column layouts replace row slices.

## 2.4.8 EXPLAIN

`EXPLAIN SELECT ...` prints the physical plan tree without executing it:

```
-> Limit(2)
   -> Sort(salary DESC)
      -> Project(name)
         -> SeqScan(emp) est=1 [Filter((dept = 1))]
```

with a selective indexed predicate the planner switches to an index scan:

```
-> Project(name)
   -> IndexScan(emp, i_emp_dept) est=7
```

and a bare PK equality never scans:

```
-> Project(name)
   -> PointGet(emp, 12)
```

and for a join:

```
-> Project(emp.name, dept.name)
   -> HashJoin(emp.dept = dept.id)
      -> SeqScan(emp)
      -> SeqScan(dept)          (build side)
```

## 2.4.9 Benchmark (TPC-B-like)

`internal/sql/tpcb_test.go` implements the TPC-B mix at scale factor 10/100/1000
(branches/tellers/accounts) plus an append-only `history` table. One iteration =
one transaction: three point `UPDATE`s, one `INSERT`, one point `SELECT`.

```
go test ./internal/sql -run XXX -bench TPCB -benchtime 2000x

BenchmarkTPCB-5                 2000    133 µs/op   (~7,500 txn/s, ~37,500 stmt/s)
BenchmarkTPCBIndexedHistory-5   2000     48 µs/op   (indexed insert + indexed read)
```

The first version of this benchmark ran at **6.81 ms/op**: every `UPDATE
accounts WHERE aid = :aid` was a 1000-row full scan. Wiring the
`pk = lit` detection through the mutation paths (and `PointGet` for
SELECT) made it **54× faster** — the same class of win the point-lookup
fast path gives any OLTP workload. `BenchmarkTPCBIndexedHistory` then sat
at **2.47 ms/op** for the opposite reason: every `INSERT` invalidated the
stats cache, so every `SELECT` re-scanned the whole growing `history`
table just to rebuild `TableStats`. Incremental stats maintenance (bump
`Rows` in place per DML, see above) dropped it to **48 µs/op — a further
52× **, at the cost of approximate NDV between refreshes. Each statement
autocommits through the MVCC/WAL layer (fsync group commit);
multi-statement transactions are future work (see Known limitations).

Semantics fixes shipped with this phase (all pinned by tests):

- **Kleene three-valued logic for `AND`/`OR`/`NOT`**: `NULL AND FALSE` was
  a hard error; it is now `FALSE` (SQL truth tables), `NULL OR TRUE` is
  `TRUE`, `NOT UNKNOWN` stays `UNKNOWN`.
- **Prefix `NOT` parses now**: `NOT dept = NULL` was a parse error even
  though `NOT` was documented and evaluated — the parser never produced
  the `UnaryOp{NOT}` node.

## 2.4.10 Testing

`internal/sql/sql_test.go`, `index_test.go`, `features_test.go`, and
`subquery_test.go` cover:
WHERE/ORDER/LIMIT, expressions, UPDATE/DELETE (incl. PK-move), GROUP BY
with all five aggregates, HAVING, ORDER BY on aggregates, equi + non-equi
joins, LEFT/RIGHT outer joins (unmatched-row preservation, NULL-fill,
nested-loop fallback for non-equi ON, `HashJoin[left]`/`NestedLoopJoin[right]`
EXPLAIN tags), INSERT…SELECT (copy, dup-PK abort, column-count mismatch), scalar subqueries
(equality/range/projection, empty→NULL, multi-row error), IN subquery +
literal lists (three-valued NOT IN with NULL), EXISTS/NOT EXISTS, correlated
subquery clean rejection, FULL OUTER JOIN (both unmatched sides, hash +
nested-loop `[full]` tags), mutation access-path routing (indexed
UPDATE/DELETE via the counter, non-selective stays on scan), and ANALYZE
stats refresh,
plan shapes via `EXPLAIN`, schema validation (PK rules, duplicate table,
drop), NULL semantics (three-valued logic, `COUNT(col)` vs `COUNT(*)`,
empty-group `AVG`), durability across reopen, MVCC snapshot reads through
the SQL layer, and concurrent engine access under `-race`; plus index
create/drop, composite indexes (leftmost-prefix choice, range-on-second-
column residual, index-vs-seq equivalence across 6 query shapes), UNIQUE
violations (insert/update/backfill, composite + NULL never collides),
index maintenance across UPDATE (incl. PK move) and DELETE,
INT/TEXT/BOOL range-scan encoding (incl. negative integers),
NULL-never-indexed, IndexScan-vs-SeqScan plan choice via EXPLAIN, and
stats Rows/NDV with incremental bump-in-place semantics.

## Known limitations

- NDV is approximate between refreshes (incremental bumps only maintain
  `Rows`); a plan made right after inserting a brand-new value
  underestimates its selectivity until the next refresh or `ANALYZE`.
- Correlated scalar subqueries, correlations inside `OR`/expressions, and
  nested correlated subqueries still error cleanly; the full dependent-join
  unnesting algorithm (Neumann & Kemper, arbitrary query shapes) is queued.
- The 25% IndexScan threshold is a fixed rule of thumb, not a calibrated
  cost model (no I/O cost constants yet).
- Rows are JSON-encoded in the KV layer; a compact binary row format is a
  queued optimization.
- Global aggregate memory is bounded by group count, not row count;
  spillable aggregation is queued with the vectorized executor.

## References

- Graefe, *Volcano — An Extensible and Parallel Query Evaluation System* (1994)
- Selinger et al., *Access Path Selection in a Relational DBMS* (1979)
- Berenson et al., *A Critique of ANSI SQL Isolation Levels* (1995)
