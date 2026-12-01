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
| `SELECT` | projection (`*`, expr, `AS`), `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY … ASC/DESC`, `LIMIT`, `JOIN … ON` (inner) |
| `INSERT` | multi-row literal values |
| `UPDATE` | `SET col = expr` with expression RHS (including `salary = salary + 10`) |
| `DELETE` | with `WHERE` |
| `CREATE/DROP TABLE` | types `INT`, `TEXT`, `BOOL`; exactly one `PRIMARY KEY` |
| `CREATE [UNIQUE] INDEX name ON t(col)` / `DROP INDEX name ON t` | single-column secondary indexes, backfilled on create |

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

`TableStats{Rows, NDV[col]}` is computed by a full scan on first use and
invalidated by **every** DML statement on the table (always-correct
invalidation; incremental maintenance is future work). Selectivity is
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
entry key:  x:<table>:<col>:<encodedValue><pkString(pk)>
entry val:  pkString(pk)
```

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

BenchmarkTPCB-5                 2000    126 µs/op   (~7,900 txn/s, ~39,600 stmt/s)
BenchmarkTPCBIndexedHistory-5   2000    2.47 ms/op  (indexed insert + indexed read;
                                                     history table grows to 2000 rows,
                                                     stats rescan per DML — see below)
```

The first version of this benchmark ran at **6.81 ms/op**: every `UPDATE
accounts WHERE aid = :aid` was a 1000-row full scan. Wiring the
`pk = lit` detection through the mutation paths (and `PointGet` for
SELECT) made it **54× faster** — the same class of win the point-lookup
fast path gives any OLTP workload. Each statement autocommits through the
MVCC/WAL layer (fsync group commit); multi-statement transactions are
future work (see Known limitations).

Semantics fixes shipped with this phase (all pinned by tests):

- **Kleene three-valued logic for `AND`/`OR`/`NOT`**: `NULL AND FALSE` was
  a hard error; it is now `FALSE` (SQL truth tables), `NULL OR TRUE` is
  `TRUE`, `NOT UNKNOWN` stays `UNKNOWN`.
- **Prefix `NOT` parses now**: `NOT dept = NULL` was a parse error even
  though `NOT` was documented and evaluated — the parser never produced
  the `UnaryOp{NOT}` node.

## 2.4.10 Testing

`internal/sql/sql_test.go` + `index_test.go` cover: WHERE/ORDER/LIMIT, expressions,
UPDATE/DELETE (incl. PK-move), GROUP BY with all five aggregates, HAVING,
ORDER BY on aggregates, equi + non-equi joins, plan shapes via `EXPLAIN`,
schema validation (PK rules, duplicate table, drop), NULL semantics
(three-valued logic, `COUNT(col)` vs `COUNT(*)`, empty-group `AVG`),
durability across reopen, MVCC snapshot reads through the SQL layer, and
concurrent engine access under `-race`; plus index create/drop, UNIQUE
violations (insert/update/backfill), index maintenance across UPDATE
(incl. PK move) and DELETE, INT/TEXT/BOOL range-scan encoding (incl.
negative integers), NULL-never-indexed, IndexScan-vs-SeqScan plan choice
via EXPLAIN, index-vs-seq result equivalence, and stats Rows/NDV +
invalidation after DML.

## Known limitations

- Stats are invalidated (not maintained) by DML: a statement planning right
  after a big write rescans the table once to recompute `TableStats`.
- Only inner joins; `LEFT/RIGHT/FULL` are not parsed yet.
- No subqueries, no `INSERT ... SELECT`.
- Indexes are single-column; composite indexes are future work.
- `UPDATE`/`DELETE` always plan as full scans; the index access path is
  wired for `SELECT` first (queued: point-write routing through indexes).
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
