# ADR-0003: Query planning and execution model

Date: 2026-02-14
Status: accepted (Phase 2.4)

## Context

Phase 2.4 needs to turn parsed SQL into results over the MVCC/LSM store.
Three decisions shape the whole layer:

1. Do we build a separate **logical plan** layer, or compile AST → physical
   operators in one step?
2. Which **executor model**: Volcano (iterator) or vectorized?
3. Which **join algorithm(s)**, and when do we get a cost-based optimizer?

## Decision

**1. Fold logical and physical planning.** `planSelect` compiles the AST
directly onto physical operators. Rationale: our SQL subset has one legal
shape per query (scan → join → filter → aggregate → sort → project →
limit); a separate logical algebra would duplicate that mapping without
enabling a choice. We revisit when the optimizer enumerates alternatives
(index selection, join reordering) — at that point `planSelect` becomes the
"logical → physical" step and gains a logical-plan input.

**2. Volcano executor now, vectorized v2.** The iterator model keeps every
operator independently testable and lets `LIMIT` short-circuit scans. We
accept its per-row virtual-call overhead; the struct shapes (rows as
`[]Value`, operators as interfaces) make a batch-at-a-time retrofit
mechanical rather than a rewrite.

**3. Heuristics first, cost-based hooks second.** Push filters into scans;
equi-join → `HashJoin` with the new table as build side; non-equi →
`NestedLoopJoin`; hash aggregation. Cost-based optimization (table stats,
selectivity, join reordering à la Selinger 1979) is deferred until tables
are large enough for plan choice to dominate — the schema catalog and scan
cardinality are the collection points.

## Consequences

- `EXPLAIN` prints the actual operator tree, so plan regressions are
  visible in review.
- Blocking operators (`HashJoin` build, `Sort`, `HashAggregate`) bound
  memory; spill-to-disk is queued work, not an unknown.
- The parser tags equi-joins (`Equi`, `OnCols`), which keeps planner logic
  free of condition-shape sniffing.
- Replacing `Next()` with `NextBatch()` is the designated vectorization
  path (docs/SQL.md §2.4.7).
