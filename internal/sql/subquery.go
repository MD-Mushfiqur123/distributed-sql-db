package sql

import (
	"fmt"
	"strings"
)

// Subquery folding: the uncorrelated special case of Neumann & Kemper's
// unnesting (BTW 2015). A subquery that references no outer row has a fixed
// value for the whole statement, so it is EXECUTED ONCE at plan time and
// replaced by a literal (scalar/EXISTS) or a materialized value list (IN).
// A filter never re-runs the subquery per row — the dependent-join trap the
// paper is about. Correlated subqueries (referencing outer columns) error
// at subquery execution with an unknown-column message; full dependent-join
// unnesting is queued (SQL.md subqueries).

// prepareSelect folds every subquery in a statement's projections, WHERE,
// and HAVING. It must run WITHOUT e.mu held: folding executes the
// subqueries, which plan under RLock — a nested RLock while a writer is
// queued would deadlock. Correlated subqueries are NOT folded: they are
// left in the tree for planSelect's decorrelate step (semi/anti-join
// unnesting, decorrelate.go).
func (e *Engine) prepareSelect(s *SelectStmt) error {
	scope := outerAliases(s)
	for i := range s.Items {
		ie, err := e.foldSubqueriesScope(s.Items[i].E, scope)
		if err != nil {
			return err
		}
		s.Items[i].E = ie
	}
	w, err := e.foldSubqueriesScope(s.Where, scope)
	if err != nil {
		return err
	}
	s.Where = w
	h, err := e.foldSubqueriesScope(s.Having, scope)
	if err != nil {
		return err
	}
	s.Having = h
	return nil
}

// foldSubqueries folds with no outer scope: mutation statements (INSERT
// VALUES, UPDATE SET/WHERE, DELETE WHERE) have no outer row to correlate
// against, so every subquery here is folded or errors as before.
func (e *Engine) foldSubqueries(x Expr) (Expr, error) {
	return e.foldSubqueriesScope(x, nil)
}

// foldSubqueriesScope walks an expression tree, replacing
// SubqueryExpr/ExistsPred with Lit and InPred with the folded (Vals) form.
// Subqueries referencing a table alias in scope (the enclosing statement's
// FROM tables) are correlated and returned unchanged.
func (e *Engine) foldSubqueriesScope(x Expr, scope map[string]bool) (Expr, error) {
	switch v := x.(type) {
	case nil:
		return nil, nil
	case SubqueryExpr:
		if e.isCorrelatedSub(v.Sel, scope) {
			return v, nil
		}
		return e.evalScalarSubquery(v.Sel)
	case ExistsPred:
		if e.isCorrelatedSub(v.Sel, scope) {
			return v, nil
		}
		res, err := e.execSelect(v.Sel)
		if err != nil {
			return nil, err
		}
		return Lit{V: len(res.Rows) > 0}, nil
	case InPred:
		if v.Vals != nil {
			return v, nil
		}
		if v.Sub != nil && e.isCorrelatedSub(v.Sub, scope) {
			return v, nil
		}
		var vals []Value
		if v.Sub != nil {
			res, err := e.execSelect(v.Sub)
			if err != nil {
				return nil, err
			}
			vals = make([]Value, 0, len(res.Rows))
			for _, r := range res.Rows {
				if len(r) != 1 {
					return nil, fmt.Errorf("sql: IN subquery must return 1 column, got %d", len(r))
				}
				vals = append(vals, r[0])
			}
		} else {
			vals = make([]Value, 0, len(v.Lits))
			for _, le := range v.Lits {
				c, err := evalConst(le)
				if err != nil {
					return nil, err
				}
				vals = append(vals, c)
			}
		}
		return InPred{E: v.E, Negated: v.Negated, Vals: vals}, nil
	case BinOp:
		l, err := e.foldSubqueriesScope(v.L, scope)
		if err != nil {
			return nil, err
		}
		r, err := e.foldSubqueriesScope(v.R, scope)
		if err != nil {
			return nil, err
		}
		if sameExpr(l, v.L) && sameExpr(r, v.R) {
			return v, nil
		}
		return BinOp{Op: v.Op, L: l, R: r}, nil
	case UnaryOp:
		ie, err := e.foldSubqueriesScope(v.E, scope)
		if err != nil {
			return nil, err
		}
		if sameExpr(ie, v.E) {
			return v, nil
		}
		return UnaryOp{Op: v.Op, E: ie}, nil
	case Func:
		ia, err := e.foldSubqueriesScope(v.Arg, scope)
		if err != nil {
			return nil, err
		}
		if sameExpr(ia, v.Arg) {
			return v, nil
		}
		return Func{Name: v.Name, Arg: ia, Star: v.Star}, nil
	}
	return x, nil
}

// outerAliases returns the lowercased table aliases visible in s's FROM
// clause — the scope a nested subquery may correlate against.
func outerAliases(s *SelectStmt) map[string]bool {
	out := map[string]bool{}
	alias := s.Alias
	if alias == "" {
		alias = s.From
	}
	if alias != "" {
		out[strings.ToLower(alias)] = true
	}
	for _, j := range s.Joins {
		ja := j.Alias
		if ja == "" {
			ja = j.Table
		}
		if ja != "" {
			out[strings.ToLower(ja)] = true
		}
	}
	return out
}

// isCorrelatedSub reports whether sel references a column of an outer table
// in scope. Unqualified columns that match no table of the subquery itself
// count as outer references (inner scope shadows outer, matching nested
// name-resolution rules). Table schemas are read under a short RLock —
// callers must not already hold e.mu (see prepareSelect).
func (e *Engine) isCorrelatedSub(sel *SelectStmt, scope map[string]bool) bool {
	if sel == nil || len(scope) == 0 {
		return false
	}
	ss, err := e.collectSubTables(sel, true)
	if err != nil {
		return false
	}
	return subReferencesScope(sel, scope, ss)
}

// subScope is a subquery's own name space: its table aliases and, per table,
// the lowercased column names.
type subScope struct {
	aliases map[string]bool
	cols    []map[string]struct{}
}

// collectSubTables gathers sel's own tables. With withLock the schema reads
// take a transient RLock (call WITHOUT e.mu held); otherwise the caller must
// already hold e.mu.RLock (planSelect).
func (e *Engine) collectSubTables(sel *SelectStmt, withLock bool) (subScope, error) {
	if withLock {
		e.mu.RLock()
		defer e.mu.RUnlock()
	}
	ss := subScope{aliases: map[string]bool{}}
	add := func(tname, alias string) error {
		if alias == "" {
			alias = tname
		}
		ss.aliases[strings.ToLower(alias)] = true
		t, err := e.schema(tname)
		if err != nil {
			return err
		}
		cols := make(map[string]struct{}, len(t.Cols))
		for _, c := range t.Cols {
			cols[strings.ToLower(c.Name)] = struct{}{}
		}
		ss.cols = append(ss.cols, cols)
		return nil
	}
	if err := add(sel.From, sel.Alias); err != nil {
		return ss, err
	}
	for _, j := range sel.Joins {
		if err := add(j.Table, j.Alias); err != nil {
			return ss, err
		}
	}
	return ss, nil
}

// subReferencesScope walks every expression of sel looking for a reference
// that resolves outside the subquery's own tables.
func subReferencesScope(sel *SelectStmt, scope map[string]bool, ss subScope) bool {
	corr := false
	var walk func(e Expr)
	walk = func(e Expr) {
		if corr || e == nil {
			return
		}
		switch x := e.(type) {
		case ColRef:
			if x.Table != "" {
				lt := strings.ToLower(x.Table)
				if !ss.aliases[lt] && scope[lt] {
					corr = true
				}
				return
			}
			for _, cols := range ss.cols {
				if _, ok := cols[strings.ToLower(x.Col)]; ok {
					return
				}
			}
			corr = true
		case BinOp:
			walk(x.L)
			walk(x.R)
		case UnaryOp:
			walk(x.E)
		case Func:
			if !x.Star {
				walk(x.Arg)
			}
		case InPred:
			walk(x.E)
		}
	}
	for _, it := range sel.Items {
		walk(it.E)
	}
	walk(sel.Where)
	for _, c := range sel.GroupBy {
		walk(c)
	}
	walk(sel.Having)
	for _, o := range sel.OrderBy {
		walk(o.E)
	}
	for _, j := range sel.Joins {
		walk(j.On)
	}
	return corr
}

// evalScalarSubquery runs a scalar subquery: exactly one column, at most one
// row (zero rows yields NULL, the SQL standard's scalar-subquery-empty rule).
func (e *Engine) evalScalarSubquery(sel *SelectStmt) (Expr, error) {
	res, err := e.execSelect(sel)
	if err != nil {
		return nil, err
	}
	if len(res.Cols) != 1 {
		return nil, fmt.Errorf("sql: scalar subquery must return 1 column, got %d", len(res.Cols))
	}
	if len(res.Rows) > 1 {
		return nil, fmt.Errorf("sql: scalar subquery returned more than 1 row (%d)", len(res.Rows))
	}
	if len(res.Rows) == 0 {
		return Lit{V: nil}, nil
	}
	return Lit{V: res.Rows[0][0]}, nil
}

// evalIn implements SQL's three-valued membership: any match is TRUE; no
// match with a NULL in the list (or a NULL probe) is UNKNOWN; else FALSE.
func evalIn(x Value, vals []Value) (Value, error) {
	if x == nil {
		return nil, nil
	}
	sawNull := false
	for _, v := range vals {
		if v == nil {
			sawNull = true
			continue
		}
		c, err := compare(x, v)
		if err != nil {
			return nil, err
		}
		if c == 0 {
			return true, nil
		}
	}
	if sawNull {
		return nil, nil
	}
	return false, nil
}

// sameExpr reports whether a folded expression is identical to its input.
// InPred carries slices, so interface comparison (==) would panic on it —
// only the comparable node shapes are compared; anything else counts as
// changed, which merely rebuilds an equal node.
func sameExpr(a, b Expr) bool {
	switch x := a.(type) {
	case Lit:
		y, ok := b.(Lit)
		return ok && x.V == y.V
	case ColRef:
		y, ok := b.(ColRef)
		return ok && x == y
	case BinOp:
		y, ok := b.(BinOp)
		return ok && x.Op == y.Op && sameExpr(x.L, y.L) && sameExpr(x.R, y.R)
	case UnaryOp:
		y, ok := b.(UnaryOp)
		return ok && x.Op == y.Op && sameExpr(x.E, y.E)
	case Func:
		y, ok := b.(Func)
		return ok && x.Name == y.Name && x.Star == y.Star && sameExpr(x.Arg, y.Arg)
	}
	return false
}
