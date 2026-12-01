package sql

import (
	"fmt"
	"strings"
)

// IN-list index seeks: `col IN (v1, …, vk)` is the union of k point ranges
// over the index keyspace — the N-argument generalization of the equality
// seek (Oracle calls the plan INLIST ITERATOR, PostgreSQL an index scan
// with = ANY). The per-value ranges are disjoint (each covers exactly one
// encoded value), so the union needs no dedup. The full WHERE stays as the
// residual filter: bounds may over-scan, never under-scan (the same
// invariant extractIndexBounds keeps), and the residual re-derives SQL's
// three-valued IN semantics for NULLs.
//
// The same two paths as equality get IN-list versions: a secondary-index
// union scan (indexUnionOp) and a PRIMARY KEY union of point lookups
// (pointUnionOp — k GetLatest calls, never a table scan). UPDATE/DELETE
// share both through rowsForMutation.

// inListVals materializes an InPred's value list: the planner-folded Vals,
// or the literal list evaluated as constants. Negated predicates never take
// an index path (a NOT IN has no representable range).
func inListVals(ip *InPred) ([]Value, bool) {
	if ip.Negated {
		return nil, false
	}
	if ip.Vals != nil {
		return ip.Vals, true
	}
	if ip.Lits == nil {
		return nil, false
	}
	vals := make([]Value, 0, len(ip.Lits))
	for _, le := range ip.Lits {
		c, err := evalConst(le)
		if err != nil {
			return nil, false
		}
		vals = append(vals, c)
	}
	return vals, true
}

// dedupeVals drops duplicate and NULL values (NULL never matches an
// equality seek and has no index entry).
func dedupeVals(vals []Value) []Value {
	out := make([]Value, 0, len(vals))
	seen := map[string]bool{}
	for _, v := range vals {
		if v == nil {
			continue
		}
		k := keyString(v)
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, v)
	}
	return out
}

// planInListIndex finds the cheapest index whose FIRST column is the probe
// column of an IN-list conjunct in where, returning the index, the coerced
// deduplicated values, and the exact combined cardinality (sum of per-point
// entry counts). ok=false when no indexed IN-list conjunct exists.
func (e *Engine) planInListIndex(t *Table, where Expr) (*IndexDef, []Value, int64, bool) {
	var best *IndexDef
	var bestVals []Value
	var bestEst int64
	for i := range t.Indexes {
		idx := &t.Indexes[i]
		col := idx.Cols[0]
		ci := colIndex(t, col)
		if ci < 0 {
			continue
		}
		for _, c := range conjunctsOf(where) {
			ip, ok := c.(InPred)
			if !ok {
				continue
			}
			cr, ok := ip.E.(ColRef)
			if !ok || !strings.EqualFold(cr.Col, col) {
				continue
			}
			raw, ok := inListVals(&ip)
			if !ok {
				continue
			}
			vals := make([]Value, 0, len(raw))
			bad := false
			for _, v := range raw {
				cv, err := coerce(v, t.Cols[ci].Type)
				if err != nil {
					bad = true
					break
				}
				vals = append(vals, cv)
			}
			if bad {
				continue
			}
			vals = dedupeVals(vals)
			if len(vals) == 0 {
				continue
			}
			var est int64
			for _, v := range vals {
				enc := encodeIndexValue(v)
				if enc == nil {
					continue
				}
				est += e.estimateIndexRows(t, idx, enc, incrementBytes(enc))
			}
			if best == nil || est < bestEst || (est == bestEst && idx.Unique && !best.Unique) {
				best, bestVals, bestEst = idx, vals, est
			}
		}
	}
	if best == nil {
		return nil, nil, 0, false
	}
	return best, bestVals, bestEst, true
}

// pkInLits extracts `pkCol IN (…)` from where, coerced to the PK column's
// type and deduplicated. ok=false when no such conjunct exists.
func pkInLits(t *Table, where Expr) ([]Value, bool) {
	pkName := ""
	pkType := ""
	for _, c := range t.Cols {
		if c.PK {
			pkName, pkType = c.Name, c.Type
		}
	}
	if pkName == "" {
		return nil, false
	}
	for _, c := range conjunctsOf(where) {
		ip, ok := c.(InPred)
		if !ok {
			continue
		}
		cr, ok := ip.E.(ColRef)
		if !ok || !strings.EqualFold(cr.Col, pkName) {
			continue
		}
		raw, ok := inListVals(&ip)
		if !ok {
			continue
		}
		vals := make([]Value, 0, len(raw))
		for _, v := range raw {
			cv, err := coerce(v, pkType)
			if err != nil {
				break
			}
			vals = append(vals, cv)
		}
		vals = dedupeVals(vals)
		if len(vals) == 0 {
			continue
		}
		return vals, true
	}
	return nil, false
}

// ---------- operators ----------

// indexUnionOp runs one index range scan per IN value and concatenates the
// (disjoint) results under the residual filter.
type indexUnionOp struct {
	e       *Engine
	t       *Table
	idx     *IndexDef
	vals    []Value
	env     *env
	filter  Expr
	estRows int64
	rows    []tableRow
	i       int
}

func (o *indexUnionOp) Open() error {
	var out []tableRow
	for _, v := range o.vals {
		enc := encodeIndexValue(v)
		if enc == nil {
			continue
		}
		rows, err := o.e.scanIndex(o.t, o.idx, enc, incrementBytes(enc), o.filter, o.env)
		if err != nil {
			return err
		}
		out = append(out, rows...)
	}
	o.rows, o.i = out, 0
	return nil
}

func (o *indexUnionOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i].row
	o.i++
	return r, nil
}

func (o *indexUnionOp) Close() error         { return nil }
func (o *indexUnionOp) children() []operator { return nil }

func (o *indexUnionOp) describe() string {
	s := fmt.Sprintf("IndexUnion(%s, %s) [%d seeks] est=%d", o.t.Name, o.idx.Name, len(o.vals), o.estRows)
	if o.filter != nil {
		s += fmt.Sprintf(" [Filter(%s)]", exprString(o.filter))
	}
	return s
}

// pointUnionOp fetches k rows by PRIMARY KEY — one GetLatest per value, the
// multi-key version of pointLookupOp.
type pointUnionOp struct {
	e       *Engine
	t       *Table
	pks     []Value
	env     *env
	filter  Expr
	estRows int64
	rows    []tableRow
	i       int
}

func (o *pointUnionOp) Open() error {
	var out []tableRow
	for _, pk := range o.pks {
		raw, found, err := o.e.db.GetLatest(rowKey(o.t.Name, pk))
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		row, err := decodeRow(raw, o.t)
		if err != nil {
			return err
		}
		if o.filter != nil {
			match, err := evalBool(o.filter, o.env, row)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
		}
		out = append(out, tableRow{key: rowKey(o.t.Name, pk), row: row})
	}
	o.rows, o.i = out, 0
	return nil
}

func (o *pointUnionOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i].row
	o.i++
	return r, nil
}

func (o *pointUnionOp) Close() error         { return nil }
func (o *pointUnionOp) children() []operator { return nil }

func (o *pointUnionOp) describe() string {
	s := fmt.Sprintf("PointUnion(%s, %d keys)", o.t.Name, len(o.pks))
	if o.filter != nil {
		s += fmt.Sprintf(" [Filter(%s)]", exprString(o.filter))
	}
	return s
}
