package sql

import "fmt"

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
// queued would deadlock.
func (e *Engine) prepareSelect(s *SelectStmt) error {
	for i := range s.Items {
		ie, err := e.foldSubqueries(s.Items[i].E)
		if err != nil {
			return err
		}
		s.Items[i].E = ie
	}
	w, err := e.foldSubqueries(s.Where)
	if err != nil {
		return err
	}
	s.Where = w
	h, err := e.foldSubqueries(s.Having)
	if err != nil {
		return err
	}
	s.Having = h
	return nil
}

// foldSubqueries walks an expression tree, replacing SubqueryExpr/ExistsPred
// with Lit and InPred with the folded (Vals) form.
func (e *Engine) foldSubqueries(x Expr) (Expr, error) {
	switch v := x.(type) {
	case nil:
		return nil, nil
	case SubqueryExpr:
		return e.evalScalarSubquery(v.Sel)
	case ExistsPred:
		res, err := e.execSelect(v.Sel)
		if err != nil {
			return nil, err
		}
		return Lit{V: len(res.Rows) > 0}, nil
	case InPred:
		if v.Vals != nil {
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
		l, err := e.foldSubqueries(v.L)
		if err != nil {
			return nil, err
		}
		r, err := e.foldSubqueries(v.R)
		if err != nil {
			return nil, err
		}
		if l == v.L && r == v.R {
			return v, nil
		}
		return BinOp{Op: v.Op, L: l, R: r}, nil
	case UnaryOp:
		ie, err := e.foldSubqueries(v.E)
		if err != nil {
			return nil, err
		}
		if ie == v.E {
			return v, nil
		}
		return UnaryOp{Op: v.Op, E: ie}, nil
	case Func:
		ia, err := e.foldSubqueries(v.Arg)
		if err != nil {
			return nil, err
		}
		if ia == v.Arg {
			return v, nil
		}
		return Func{Name: v.Name, Arg: ia, Star: v.Star}, nil
	}
	return x, nil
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
