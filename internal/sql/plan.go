package sql

import (
	"fmt"
)

// planSelect builds a physical plan (heuristic optimizer):
//
//   - single-table WHERE predicates are pushed into the scan operator;
//   - equi-joins become HashJoin, other join conditions become NestedLoopJoin;
//   - GROUP BY / aggregates use hash aggregation (one pass, per-group state);
//   - ORDER BY becomes a Sort below the projection, LIMIT sits on top.
//
// It returns the plan root, the output column names, and (for grouped plans)
// the aggregate expressions in groupOp output order.
func (e *Engine) planSelect(s *SelectStmt) (operator, []string, []Expr, error) {
	specs, err := e.decorrelate(s)
	if err != nil {
		return nil, nil, nil, err
	}
	base, err := e.schema(s.From)
	if err != nil {
		return nil, nil, nil, err
	}
	alias := s.Alias
	if alias == "" {
		alias = s.From
	}
	env := newEnv()
	env.addTable(alias, base)

	left := operator(&tableScanOp{e: e, t: base, env: singleEnv(base, alias)})
	if s.Where != nil && len(s.Joins) == 0 {
		if err := walkRefs(s.Where, env); err != nil {
			return nil, nil, nil, err
		}
		// Point-lookup fast path: `pk = lit` is one GetLatest on the row
		// key — never a scan.
		if pk, ok := pkEqLit(base, s.Where); ok {
			left = &pointLookupOp{e: e, t: base, pk: pk, env: singleEnv(base, alias)}
		} else if pks, ok := pkInLits(base, s.Where); ok {
			left = &pointUnionOp{e: e, t: base, pks: pks, env: singleEnv(base, alias), filter: s.Where, estRows: int64(len(pks))}
		} else {
			left = e.planScan(s, base, env, alias)
		}
	}
	plan := left

	tables := []*Table{base}
	aliases := []string{alias}

	for _, j := range s.Joins {
		rt, err := e.schema(j.Table)
		if err != nil {
			return nil, nil, nil, err
		}
		ra := j.Alias
		if ra == "" {
			ra = j.Table
		}
		rightEnv := singleEnv(rt, ra)
		if j.Equi {
			lk, rk, err := matchEquiSides(j.OnCols, env, rightEnv)
			if err != nil {
				return nil, nil, nil, err
			}
			plan = &hashJoinOp{e: e, left: plan, rightT: rt, rightE: rightEnv, kind: j.Kind, leftKey: lk, rightKey: rk, resEnv: env}
		} else {
			plan = &nestedLoopJoinOp{e: e, left: plan, rightT: rt, rightE: rightEnv, kind: j.Kind, on: j.On, resEnv: env}
		}
		env.addTable(ra, rt)
		if err := walkRefs(j.On, env); err != nil {
			return nil, nil, nil, err
		}
		tables = append(tables, rt)
		aliases = append(aliases, ra)
	}

	if s.Where != nil && len(s.Joins) > 0 {
		if err := walkRefs(s.Where, env); err != nil {
			return nil, nil, nil, err
		}
		plan = &filterOp{in: plan, env: env, cond: s.Where}
	}

	for i := range specs {
		sp := &specs[i]
		plan = &semiJoinOp{
			e: e, left: plan,
			subT: sp.subT, subE: sp.subE, filter: sp.subFilter,
			outerKey: sp.outerKey, innerKey: sp.innerKey, resEnv: env,
			anti: sp.anti, notIn: sp.notIn,
		}
	}

	if len(s.GroupBy) > 0 || hasAggregate(s.Items) {
		return e.planGrouped(s, plan, env, tables)
	}

	if len(s.OrderBy) > 0 {
		keys := make([]Expr, len(s.OrderBy))
		desc := make([]bool, len(s.OrderBy))
		for i, it := range s.OrderBy {
			if err := walkRefs(it.E, env); err != nil {
				return nil, nil, nil, err
			}
			keys[i] = it.E
			desc[i] = it.Desc
		}
		plan = &sortOp{in: plan, keys: keys, env: env, desc: desc}
	}
	plan = &projectOp{in: plan, env: env, items: s.Items}
	if s.Limit != nil {
		plan = &limitOp{in: plan, n: *s.Limit}
	}
	cols, err := selectColumns(s, tables)
	if err != nil {
		return nil, nil, nil, err
	}
	return plan, cols, nil, nil
}

// planScan picks the single-table access path by cost: PointGet is chosen
// earlier (pk = lit); here an index range scan wins when the range touches
// no more than ~25% of the table (idxEst*4 <= rows — the classic rule of
// thumb that models the per-entry point-lookup overhead); otherwise a
// filtered SeqScan.
func (e *Engine) planScan(s *SelectStmt, base *Table, env *env, alias string) operator {
	rows := e.tableStats(base).Rows
	if idx, vals, est, ok := e.planInListIndex(base, s.Where); ok && est*4 <= rows {
		return &indexUnionOp{
			e: e, t: base, idx: idx, vals: vals,
			env: singleEnv(base, alias), filter: s.Where,
			estRows: est,
		}
	}
	if idx := findIndexFor(base, s.Where); idx != nil {
		lo, hi, residual := extractIndexBounds(s.Where, idx)
		idxEst := e.estimateIndexRows(base, idx, lo, hi)
		if idxEst*4 <= rows {
			return &indexScanOp{
				e: e, t: base, idx: idx,
				lo: lo, hi: hi,
				env: singleEnv(base, alias), filter: residual,
				estRows: idxEst,
			}
		}
	}
	return &tableScanOp{e: e, t: base, env: singleEnv(base, alias), filter: s.Where, estRows: e.estimateRows(base, s.Where)}
}

// planGrouped wires Aggregate -> Sort -> Project -> Limit. The aggregate
// output row is [group values..., aggregate finals...]; a synthetic "g" table
// lets downstream operators resolve group columns and aggregate calls by
// their canonical names.
func (e *Engine) planGrouped(s *SelectStmt, plan operator, inEnv *env, tables []*Table) (operator, []string, []Expr, error) {
	groups := map[string]bool{}
	for _, c := range s.GroupBy {
		if _, err := inEnv.resolve(c); err != nil {
			return nil, nil, nil, err
		}
		groups[exprString(c)] = true
	}
	for _, it := range s.Items {
		if it.Star {
			return nil, nil, nil, fmt.Errorf("sql: SELECT * cannot be used with GROUP BY / aggregates")
		}
		if err := checkGroupExpr(it.E, groups); err != nil {
			return nil, nil, nil, err
		}
	}
	aggs := collectAggs(s.Items)
	plan = &groupOp{in: plan, inEnv: inEnv, groups: s.GroupBy, aggs: aggs}
	gEnv := groupEnv(s.GroupBy, aggs)

	if s.Having != nil {
		plan = &filterOp{in: plan, env: gEnv, cond: regroup(s.Having)}
	}

	if len(s.OrderBy) > 0 {
		keys := make([]Expr, len(s.OrderBy))
		desc := make([]bool, len(s.OrderBy))
		for i, it := range s.OrderBy {
			name := exprString(it.E)
			if _, err := gEnv.resolve(ColRef{Table: "g", Col: name}); err != nil {
				return nil, nil, nil, fmt.Errorf("sql: ORDER BY %s on a grouped query must reference a group column or aggregate", name)
			}
			keys[i] = regroup(it.E)
			desc[i] = it.Desc
		}
		plan = &sortOp{in: plan, keys: keys, env: gEnv, desc: desc}
	}

	gItems := make([]SelectItem, len(s.Items))
	for i, it := range s.Items {
		gItems[i] = SelectItem{E: regroup(it.E), Alias: it.Alias}
	}
	plan = &projectOp{in: plan, env: gEnv, items: gItems}
	if s.Limit != nil {
		plan = &limitOp{in: plan, n: *s.Limit}
	}
	cols, err := selectColumns(s, tables)
	if err != nil {
		return nil, nil, nil, err
	}
	return plan, cols, aggs, nil
}

// matchEquiSides decides which side of an equi-join condition belongs to the
// already-joined tables (the probe side) and which to the new table (the
// build side).
func matchEquiSides(cols [2]ColRef, leftEnv, rightEnv *env) (ColRef, ColRef, error) {
	if _, err := leftEnv.resolve(cols[0]); err == nil {
		if _, err := rightEnv.resolve(cols[1]); err == nil {
			return cols[0], cols[1], nil
		}
	}
	if _, err := leftEnv.resolve(cols[1]); err == nil {
		if _, err := rightEnv.resolve(cols[0]); err == nil {
			return cols[1], cols[0], nil
		}
	}
	return ColRef{}, ColRef{}, fmt.Errorf("sql: join condition must reference columns from both sides")
}

func groupEnv(groups []ColRef, aggs []Expr) *env {
	defs := make([]ColDef, 0, len(groups)+len(aggs))
	for _, c := range groups {
		defs = append(defs, ColDef{Name: exprString(c), Type: "INT"})
	}
	for _, a := range aggs {
		defs = append(defs, ColDef{Name: exprString(a), Type: "INT"})
	}
	return singleEnv(&Table{Name: "g", Cols: defs}, "g")
}

// regroup rewrites a grouped select/having expression so it resolves against
// the aggregate output row: every column reference and aggregate call becomes
// a column of the synthetic "g" table keyed by its canonical name.
func regroup(e Expr) Expr {
	switch x := e.(type) {
	case ColRef:
		return ColRef{Table: "g", Col: exprString(x)}
	case Func:
		return ColRef{Table: "g", Col: exprString(x)}
	case BinOp:
		return BinOp{Op: x.Op, L: regroup(x.L), R: regroup(x.R)}
	case UnaryOp:
		return UnaryOp{Op: x.Op, E: regroup(x.E)}
	case InPred:
		return InPred{E: regroup(x.E), Vals: x.Vals}
	}
	return e
}

func checkGroupExpr(e Expr, groups map[string]bool) error {
	switch x := e.(type) {
	case ColRef:
		if !groups[exprString(x)] {
			return fmt.Errorf("sql: column %s must appear in GROUP BY or be used in an aggregate", exprString(x))
		}
	case BinOp:
		if err := checkGroupExpr(x.L, groups); err != nil {
			return err
		}
		return checkGroupExpr(x.R, groups)
	case UnaryOp:
		return checkGroupExpr(x.E, groups)
	}
	return nil
}

func walkRefs(e Expr, env *env) error {
	switch x := e.(type) {
	case ColRef:
		_, err := env.resolve(x)
		return err
	case BinOp:
		if err := walkRefs(x.L, env); err != nil {
			return err
		}
		return walkRefs(x.R, env)
	case UnaryOp:
		return walkRefs(x.E, env)
	case Func:
		if x.Star {
			return nil
		}
		return walkRefs(x.Arg, env)
	}
	return nil
}

func hasAggregate(items []SelectItem) bool {
	for _, it := range items {
		if containsFunc(it.E) {
			return true
		}
	}
	return false
}

func containsFunc(e Expr) bool {
	switch x := e.(type) {
	case Func:
		return true
	case BinOp:
		return containsFunc(x.L) || containsFunc(x.R)
	case UnaryOp:
		return containsFunc(x.E)
	}
	return false
}

func collectAggs(items []SelectItem) []Expr {
	var aggs []Expr
	seen := map[string]bool{}
	for _, it := range items {
		appendAggs(it.E, &aggs, seen)
	}
	return aggs
}

func appendAggs(e Expr, aggs *[]Expr, seen map[string]bool) {
	switch x := e.(type) {
	case Func:
		name := exprString(x)
		if !seen[name] {
			seen[name] = true
			*aggs = append(*aggs, x)
		}
	case BinOp:
		appendAggs(x.L, aggs, seen)
		appendAggs(x.R, aggs, seen)
	case UnaryOp:
		appendAggs(x.E, aggs, seen)
	}
}

func selectColumns(s *SelectStmt, tables []*Table) ([]string, error) {
	var cols []string
	for _, it := range s.Items {
		switch {
		case it.Star:
			for _, t := range tables {
				for _, c := range t.Cols {
					cols = append(cols, c.Name)
				}
			}
		case it.Alias != "":
			cols = append(cols, it.Alias)
		default:
			cols = append(cols, exprString(it.E))
		}
	}
	return cols, nil
}

// execSelect plans and materializes a SELECT result.
func (e *Engine) execSelect(s *SelectStmt) (*Result, error) {
	if err := e.prepareSelect(s); err != nil {
		return nil, err
	}
	e.mu.RLock()
	plan, cols, _, err := e.planSelect(s)
	e.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if err := plan.Open(); err != nil {
		plan.Close()
		return nil, err
	}
	defer plan.Close()
	var rows []Row
	for {
		row, err := plan.Next()
		if err != nil {
			return nil, err
		}
		if row == nil {
			break
		}
		rows = append(rows, row)
	}
	return &Result{Cols: cols, Rows: rows}, nil
}
