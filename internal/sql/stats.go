package sql

import (
	"fmt"
	"sync"
)

// TableStats are cached per-table cardinalities driving the cost-based
// planner: row count and per-column number of distinct values (NDV). Stats
// are computed by a full scan on first use, then maintained INCREMENTALLY:
// INSERT/DELETE bump the cached row count in place (no rescan per DML), and
// the cache is only fully invalidated on schema changes (CREATE/DROP INDEX,
// DROP TABLE). NDV is approximate between refreshes — the same trade the
// production optimizers make with sampled ANALYZE output (see SQL.md).
type TableStats struct {
	Rows int64
	NDV  map[string]int64
}

// statsCache guards lazy per-table statistics.
type statsCache struct {
	mu    sync.Mutex
	table map[string]*TableStats
}

func (c *statsCache) get(name string) *TableStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.table[name]
}

func (c *statsCache) set(name string, s *TableStats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.table[name] = s
}

func (c *statsCache) drop(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.table, name)
}

// bump moves a cached table's row count by delta without a rescan; a no-op
// when stats were never computed (they stay lazily accurate).
func (c *statsCache) bump(name string, delta int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.table[name]; ok {
		s.Rows += delta
	}
}

// tableStats returns cached stats, computing them by scan on miss. Callers
// may hold e.mu.RLock; statsMu never nests with e.mu (see SQL.md §locks).
func (e *Engine) tableStats(t *Table) *TableStats {
	if s := e.stats.get(t.Name); s != nil {
		return s
	}
	s := &TableStats{NDV: map[string]int64{}}
	distinct := make([]map[string]struct{}, len(t.Cols))
	for i := range distinct {
		distinct[i] = map[string]struct{}{}
	}
	err := e.db.ScanLatest(tablePrefix(t.Name), incrementBytes(tablePrefix(t.Name)), func(_, v []byte) bool {
		row, derr := decodeRow(v, t)
		if derr != nil {
			return false
		}
		s.Rows++
		for i, cv := range row {
			if cv == nil {
				continue
			}
			distinct[i][fmt.Sprint(cv)] = struct{}{}
		}
		return true
	})
	if err != nil {
		s = &TableStats{Rows: 0, NDV: map[string]int64{}}
	}
	for i, c := range t.Cols {
		s.NDV[c.Name] = int64(len(distinct[i]))
	}
	e.stats.set(t.Name, s)
	return s
}

// invalidateStats drops cached stats for a table (DML hook).
func (e *Engine) invalidateStats(table string) { e.stats.drop(table) }

// Default selectivity for predicates with no statistics signal (equality on
// unknown distribution): 1/3 — the textbook heuristic.
const defaultSel = 1.0 / 3.0

// selectivity estimates the fraction of rows matching a predicate, from
// cached NDV: equality = 1/NDV, ranges = 1/3, AND multiplies, OR adds with
// overlap correction, NOT complements.
func (e *Engine) selectivity(t *Table, where Expr) float64 {
	if where == nil {
		return 1
	}
	switch x := where.(type) {
	case BinOp:
		switch x.Op {
		case "AND":
			return e.selectivity(t, x.L) * e.selectivity(t, x.R)
		case "OR":
			l, r := e.selectivity(t, x.L), e.selectivity(t, x.R)
			return l + r - l*r
		case "=", "!=", "<>", "<", ">", "<=", ">=":
			col, _, ok := colLitPair(&x)
			if !ok {
				return defaultSel
			}
			ndv := e.tableStats(t).NDV[col]
			if ndv <= 0 {
				ndv = 1
			}
			switch x.Op {
			case "=":
				return 1 / float64(ndv)
			case "!=", "<>":
				return 1 - 1/float64(ndv)
			default:
				return defaultSel
			}
		}
	case UnaryOp:
		if x.Op == "NOT" {
			return 1 - e.selectivity(t, x.E)
		}
	case InPred:
		cr, ok := x.E.(ColRef)
		if !ok {
			return defaultSel
		}
		vals := x.Vals
		if vals == nil {
			vals = make([]Value, 0, len(x.Lits))
			for _, le := range x.Lits {
				c, err := evalConst(le)
				if err != nil {
					return defaultSel
				}
				vals = append(vals, c)
			}
		}
		ndv := e.tableStats(t).NDV[cr.Col]
		if ndv <= 0 {
			ndv = 1
		}
		seen := map[string]bool{}
		for _, v := range vals {
			if v != nil {
				seen[keyString(v)] = true
			}
		}
		sel := float64(len(seen)) / float64(ndv)
		if sel > 1 {
			sel = 1
		}
		if x.Negated {
			sel = 1 - sel
		}
		return sel
	}
	return defaultSel
}

// colLitPair extracts (columnName, literal, ok) from col=lit or lit=col.
func colLitPair(x *BinOp) (string, Value, bool) {
	if cr, ok := x.L.(ColRef); ok {
		if l, ok := x.R.(Lit); ok {
			return cr.Col, l.V, true
		}
	}
	if cr, ok := x.R.(ColRef); ok {
		if l, ok := x.L.(Lit); ok {
			return cr.Col, l.V, true
		}
	}
	return "", nil, false
}

// estimateRows estimates rows produced by filtering a table with where.
func (e *Engine) estimateRows(t *Table, where Expr) int64 {
	rows := e.tableStats(t).Rows
	sel := e.selectivity(t, where)
	est := int64(float64(rows) * sel)
	if est < 0 {
		est = 0
	}
	return est
}
