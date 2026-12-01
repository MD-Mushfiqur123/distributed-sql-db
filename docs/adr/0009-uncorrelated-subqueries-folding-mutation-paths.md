# ADR-0009: Uncorrelated subqueries by plan-time folding, mutation access paths, FULL JOIN

Date: Phase 3.2
Status: accepted

## Context

The SQL layer had no subqueries, mutations used the index-free scan path
for everything except `pk = lit`, and the join family stopped at
LEFT/RIGHT. Four sources drove the design:

- **Neumann & Kemper, "Unnesting Arbitrary Queries" (BTW 2015)** —
  correlated subqueries evaluated as dependent joins are the classic O(n^2)
  trap; unnesting them is worth orders of magnitude. Their full algorithm
  handles arbitrary correlation; the UNCORRELATED case needs none of it —
  a subquery with no outer references has a fixed value per statement.
- **PostgreSQL semantics** for `IN` / `NOT IN` under three-valued logic
  (`NOT IN` with a NULL in the list is never TRUE).
- **Selinger (1979)** — the access-path cost model should not care whether
  the scan feeds a SELECT or a mutation.
- The existing join operators already carried `kind` + matched-marking
  machinery from the outer-join round.

## Decision

### 1. Subqueries fold to literals at plan time

Parser produces three AST nodes: `SubqueryExpr` (scalar `(SELECT ...)`),
`InPred` (`[NOT] IN (SELECT ... | lit, ...)`), `ExistsPred` (`EXISTS`). At
plan time — before any lock is taken — `prepareSelect` walks the
statement's projections, WHERE, and HAVING (and the mutation paths walk
SET/VALUES) and:

- executes each subquery once via the normal `execSelect` path (full
  planner: indexes, joins, aggregates all apply);
- replaces scalar/EXISTS with a `Lit` and IN with a materialized
  `InPred{Vals}`.

No filter ever re-executes a subquery per row. Correlated subqueries fail
at subquery execution with a clean unknown-column error — a wrong answer is
impossible by construction. Full dependent-join unnesting (Neumann-Kemper)
remains queued; this special case delivers the common forms (`WHERE x =
(SELECT MAX(x) ...)`, `IN (SELECT ...)`, `EXISTS`) at zero per-row cost.

The lock rule is the subtle part: folding executes subqueries, which plan
under `RLock`. Folding must therefore happen while holding NO engine lock,
or a nested `RLock` with a queued writer could deadlock. Every entry point
(`execSelect`, `EXPLAIN`, `INSERT ... SELECT`, mutations) folds before
taking its lock.

### 2. Mutations share the SELECT access paths

`rowsForMutation` now applies the identical cost ladder as `planScan`:
PK point lookup -> secondary-index range scan (<= ~25% of table, composite
leftmost-prefix bounds included, residual filter per row) -> filtered table
scan. An `atomic.Int64` counter (`mutationIndexScans`) makes the routing
test-observable.

### 3. FULL OUTER JOIN completes the join family

Both join operators gain the `"full"` kind: unmatched left rows NULL-fill
while streaming (LEFT behavior), unmarked right rows emit with a NULL left
prefix after the left side drains (RIGHT behavior). No third pass or new
operator needed — the two existing mechanisms compose.

### 4. ANALYZE bounds the stats approximation

Incremental bumps (ADR-0008) keep `Rows` exact but NDV approximate.
`ANALYZE [TABLE] t` drops and recomputes the cached stats, giving users an
explicit refresh point like PostgreSQL's `ANALYZE`.

## Alternatives considered

- **Per-row subquery execution with an engine-level cache**: correct but
  keeps a hash lookup per row per subquery and complicates cache
  invalidation; folding makes the subquery literally disappear from the
  execution plan. Rejected.
- **Fold at parse time**: impossible — the parser has no engine/schema
  access, and folding column references must wait for the schema.
- **A dedicated `fullOuterJoinOp`**: duplicates both operators' logic;
  the `kind` field needed three branch changes per operator instead.

## Consequences

- Subquery forms work in WHERE/HAVING/projection/SET/VALUES with SQL
  three-valued semantics, pinned by `subquery_test.go` (scalar empty->NULL,
  multi-row error, NOT IN with NULL, correlated rejection).
- UPDATE/DELETE on an indexed column no longer scan the table.
- `EXPLAIN` remains literal-accurate: folded subqueries show up as the
  values they produced, matching what the executor will actually do.
- Queued: correlated subquery unnesting (dependent join -> derived table +
  outer join, per Neumann-Kemper), index seeks for `IN` value lists.

## References

- Neumann & Kemper, *Unnesting Arbitrary Queries* (BTW 2015)
- Berenson et al., *A Critique of ANSI SQL Isolation Levels* (1995) —
  three-valued predicate semantics
- PostgreSQL docs — `IN`/`NOT IN` NULL behavior, `ANALYZE`
- Selinger et al. (1979) — shared access-path cost model
