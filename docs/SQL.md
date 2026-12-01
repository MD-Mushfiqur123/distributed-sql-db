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

Expressions: `AND/OR/NOT`, `= != <> < > <= >=`, `+ - * /`, `IS [NOT] NULL`,
unary minus, literals (`INT`, string, `TRUE/FALSE`, `NULL`), aggregates
`COUNT/SUM/MIN/MAX/AVG` (`COUNT(*)` included). Qualification (`emp.name`)
and table aliases are supported everywhere.

Semantics that were deliberately matched to real SQL:

- **Three-valued logic**: `v = NULL` evaluates to UNKNOWN and the row is
  filtered out (never matches); only `IS NULL` tests NULL-ness.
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

Heuristic, in this order:

1. **Predicate pushdown**: a single-table `WHERE` is evaluated inside the
   scan, not as a separate `Filter` node.
2. **Join algorithm selection**: equi-`ON` → `HashJoin` (build the smaller
   conceptual side, the newly joined table); otherwise `NestedLoopJoin`.
3. **Aggregate placement**: grouping happens before sort/projection;
   `HAVING` filters aggregate output rows.
4. Column resolution and validation (unknown/ambiguous columns, non-GROUP-BY
   columns outside aggregates, invalid `SELECT *` with grouping) happen at
   plan time — errors never surface mid-execution.

Cost-based optimization (table stats, selectivity) is deliberately deferred;
the hooks for it are `Table` metadata and scan cardinality, documented in
ADR-0003.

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
         -> SeqScan(emp) [Filter((dept = 1))]
```

and for a join:

```
-> Project(emp.name, dept.name)
   -> HashJoin(emp.dept = dept.id)
      -> SeqScan(emp)
      -> SeqScan(dept)          (build side)
```

## 2.4.9 Benchmark

`SELECT` throughput is dominated by the underlying scan; see
`docs/BENCHMARKS.md` for the storage numbers. A TPC-B-style SQL benchmark
(update-heavy with branch/teller/account-like tables) lands with Phase 2.6
once the distributed layer exists — the hook is `cmd/dbench`.

## 2.4.10 Testing

`internal/sql/sql_test.go` covers: WHERE/ORDER/LIMIT, expressions,
UPDATE/DELETE (incl. PK-move), GROUP BY with all five aggregates, HAVING,
ORDER BY on aggregates, equi + non-equi joins, plan shapes via `EXPLAIN`,
schema validation (PK rules, duplicate table, drop), NULL semantics
(three-valued logic, `COUNT(col)` vs `COUNT(*)`, empty-group `AVG`),
durability across reopen, MVCC snapshot reads through the SQL layer, and
concurrent engine access under `-race`.

## Known limitations

- Only inner joins; `LEFT/RIGHT/FULL` are not parsed yet.
- No subqueries, no `INSERT ... SELECT`, no secondary indexes (plans always
  scan; the `EXPLAIN` output names the access path so this is visible).
- Rows are JSON-encoded in the KV layer; a compact binary row format is a
  queued optimization.
- Global aggregate memory is bounded by group count, not row count;
  spillable aggregation is queued with the vectorized executor.

## References

- Graefe, *Volcano — An Extensible and Parallel Query Evaluation System* (1994)
- Selinger et al., *Access Path Selection in a Relational DBMS* (1979)
- Berenson et al., *A Critique of ANSI SQL Isolation Levels* (1995)
