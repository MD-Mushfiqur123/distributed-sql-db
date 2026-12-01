package sql

import (
	"fmt"
	"sort"
	"strings"
)

// Row is one tuple: a slice of scalar values.
type Row = []Value

// operator is a Volcano node (Graefe 1994): pull-based iterators.
type operator interface {
	Open() error
	Next() (Row, error)
	Close() error
	children() []operator
	describe() string
}

// ---------- scan ----------

type tableScanOp struct {
	e       *Engine
	t       *Table
	env     *env
	filter  Expr
	estRows int64
	rows    []tableRow
	i       int
}

// pointLookupOp fetches a single row by PRIMARY KEY: one GetLatest on the
// row key — no scan at all (the TPC-B hot path).
type pointLookupOp struct {
	e    *Engine
	t    *Table
	pk   Value
	env  *env
	rows []tableRow
	i    int
}

func (o *pointLookupOp) Open() error {
	raw, found, err := o.e.db.GetLatest(rowKey(o.t.Name, o.pk))
	if err != nil {
		return err
	}
	if !found {
		o.rows = nil
	} else {
		row, err := decodeRow(raw, o.t)
		if err != nil {
			return err
		}
		o.rows = []tableRow{{key: rowKey(o.t.Name, o.pk), row: row}}
	}
	o.i = 0
	return nil
}
func (o *pointLookupOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i].row
	o.i++
	return r, nil
}
func (o *pointLookupOp) Close() error         { return nil }
func (o *pointLookupOp) children() []operator { return nil }
func (o *pointLookupOp) describe() string {
	return fmt.Sprintf("PointGet(%s, %v)", o.t.Name, o.pk)
}

// indexScanOp reads a table through a secondary index: one range scan over
// the index entries, then one point lookup per entry's PK (the classic
// non-clustered secondary index read path).
type indexScanOp struct {
	e       *Engine
	t       *Table
	idx     *IndexDef
	lo, hi  []byte
	env     *env
	filter  Expr
	estRows int64
	rows    []tableRow
	i       int
}

func (o *indexScanOp) Open() error {
	rows, err := o.e.scanIndex(o.t, o.idx, o.lo, o.hi, o.filter, o.env)
	if err != nil {
		return err
	}
	o.rows = rows
	o.i = 0
	return nil
}
func (o *indexScanOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i].row
	o.i++
	return r, nil
}
func (o *indexScanOp) Close() error { return nil }
func (o *indexScanOp) children() []operator {
	return nil
}
func (o *indexScanOp) describe() string {
	s := fmt.Sprintf("IndexScan(%s, %s) est=%d", o.t.Name, o.idx.Name, o.estRows)
	if o.filter != nil {
		s += fmt.Sprintf(" [Filter(%s)]", exprString(o.filter))
	}
	return s
}

func (o *tableScanOp) Open() error {
	rows, err := o.e.scanTable(o.t, o.filter, o.env)
	if err != nil {
		return err
	}
	o.rows = rows
	o.i = 0
	return nil
}

func (o *tableScanOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i].row
	o.i++
	return r, nil
}

func (o *tableScanOp) Close() error { return nil }
func (o *tableScanOp) children() []operator {
	return nil
}
func (o *tableScanOp) describe() string {
	s := fmt.Sprintf("SeqScan(%s) est=%d", o.t.Name, o.estRows)
	if o.filter != nil {
		s += fmt.Sprintf(" [Filter(%s)]", exprString(o.filter))
	}
	return s
}

// ---------- filter ----------

type filterOp struct {
	in   operator
	env  *env
	cond Expr
}

func (o *filterOp) Open() error          { return o.in.Open() }
func (o *filterOp) Close() error         { return o.in.Close() }
func (o *filterOp) children() []operator { return []operator{o.in} }
func (o *filterOp) describe() string {
	return "Filter(" + exprString(o.cond) + ")"
}

func (o *filterOp) Next() (Row, error) {
	for {
		row, err := o.in.Next()
		if err != nil || row == nil {
			return nil, err
		}
		ok, err := evalBool(o.cond, o.env, row)
		if err != nil {
			return nil, err
		}
		if ok {
			return row, nil
		}
	}
}

// ---------- nested-loop join (general inner join) ----------

type nestedLoopJoinOp struct {
	e         *Engine
	left      operator
	rightT    *Table
	rightE    *env
	kind      string // "inner" | "left" | "right"
	on        Expr
	resEnv    *env
	rightRows []Row
	matched   []bool
	leftWidth int
	ri        int
	ru        int
	cur       Row
	hadMatch  bool
}

func (o *nestedLoopJoinOp) Open() error {
	if err := o.left.Open(); err != nil {
		return err
	}
	rows, err := o.e.scanTable(o.rightT, nil, o.rightE)
	if err != nil {
		return err
	}
	o.rightRows = make([]Row, len(rows))
	o.matched = make([]bool, len(rows))
	for i, tr := range rows {
		o.rightRows[i] = tr.row
	}
	o.leftWidth, o.ri, o.ru, o.cur, o.hadMatch = 0, 0, 0, nil, false
	return nil
}

func (o *nestedLoopJoinOp) Close() error { return o.left.Close() }
func (o *nestedLoopJoinOp) children() []operator {
	return []operator{o.left}
}
func (o *nestedLoopJoinOp) describe() string {
	return fmt.Sprintf("NestedLoopJoin%s(%s, ON %s)", joinKindTag(o.kind), o.rightT.Name, exprString(o.on))
}

// joinKindTag renders the EXPLAIN prefix for a join kind.
func joinKindTag(kind string) string {
	switch kind {
	case "left":
		return "[left]"
	case "right":
		return "[right]"
	case "full":
		return "[full]"
	}
	return ""
}

func (o *nestedLoopJoinOp) Next() (Row, error) {
	for {
		if o.cur == nil {
			l, err := o.left.Next()
			if err != nil {
				return nil, err
			}
			if l == nil {
				if o.kind != "right" && o.kind != "full" {
					return nil, nil
				}
				for o.ru < len(o.rightRows) {
					i := o.ru
					o.ru++
					if !o.matched[i] {
						out := make(Row, 0, o.leftWidth+len(o.rightT.Cols))
						out = append(out, make(Row, o.leftWidth)...)
						return append(out, o.rightRows[i]...), nil
					}
				}
				return nil, nil
			}
			if o.leftWidth == 0 {
				o.leftWidth = len(l)
			}
			if o.kind == "left" || o.kind == "full" {
				o.hadMatch = false
			}
			o.cur = l
			o.ri = 0
		}
		if o.ri >= len(o.rightRows) {
			if (o.kind == "left" || o.kind == "full") && !o.hadMatch {
				l := o.cur
				o.cur = nil
				out := make(Row, 0, len(l)+len(o.rightT.Cols))
				out = append(out, l...)
				return append(out, make(Row, len(o.rightT.Cols))...), nil
			}
			o.cur = nil
			continue
		}
		r := o.rightRows[o.ri]
		o.ri++
		combined := append(append(Row(nil), o.cur...), r...)
		ok, err := evalBool(o.on, o.resEnv, combined)
		if err != nil {
			return nil, err
		}
		if ok {
			if o.kind == "right" || o.kind == "full" {
				o.matched[o.ri-1] = true
			}
			if o.kind == "left" || o.kind == "full" {
				o.hadMatch = true
			}
			return combined, nil
		}
	}
}

// ---------- hash join (equi-join fast path) ----------

type hashJoinOp struct {
	e        *Engine
	left     operator
	rightT   *Table
	rightE   *env
	kind     string // "inner" | "left" | "right"
	leftKey  ColRef
	rightKey ColRef
	resEnv   *env

	rightRows []Row
	matched   []bool
	byKey     map[string][]int
	leftWidth int
	matches   []int
	ri        int
	ru        int
	cur       Row
}

func (o *hashJoinOp) Open() error {
	if err := o.left.Open(); err != nil {
		return err
	}
	rows, err := o.e.scanTable(o.rightT, nil, o.rightE)
	if err != nil {
		return err
	}
	o.rightRows = make([]Row, len(rows))
	o.matched = make([]bool, len(rows))
	o.byKey = map[string][]int{}
	rk, err := o.rightE.resolve(o.rightKey)
	if err != nil {
		return err
	}
	for i, tr := range rows {
		o.rightRows[i] = tr.row
		k := keyString(tr.row[rk])
		o.byKey[k] = append(o.byKey[k], i)
	}
	o.leftWidth, o.matches, o.ri, o.ru, o.cur = 0, nil, 0, 0, nil
	return nil
}

func (o *hashJoinOp) Close() error { return o.left.Close() }
func (o *hashJoinOp) children() []operator {
	return []operator{o.left}
}
func (o *hashJoinOp) describe() string {
	return fmt.Sprintf("HashJoin%s(%s.%s = %s.%s)", joinKindTag(o.kind), o.leftKey.Table, o.leftKey.Col, o.rightKey.Table, o.rightKey.Col)
}

func keyString(v Value) string {
	return fmt.Sprintf("%#v", v)
}

func (o *hashJoinOp) Next() (Row, error) {
	for {
		if o.cur == nil {
			l, err := o.left.Next()
			if err != nil {
				return nil, err
			}
			if l == nil {
				if o.kind != "right" && o.kind != "full" {
					return nil, nil
				}
				for o.ru < len(o.rightRows) {
					i := o.ru
					o.ru++
					if !o.matched[i] {
						out := make(Row, 0, o.leftWidth+len(o.rightT.Cols))
						out = append(out, make(Row, o.leftWidth)...)
						return append(out, o.rightRows[i]...), nil
					}
				}
				return nil, nil
			}
			if o.leftWidth == 0 {
				o.leftWidth = len(l)
			}
			lk, err := o.resEnv.resolve(o.leftKey)
			if err != nil {
				return nil, err
			}
			idxs := o.byKey[keyString(l[lk])]
			if (o.kind == "left" || o.kind == "full") && len(idxs) == 0 {
				out := make(Row, 0, len(l)+len(o.rightT.Cols))
				out = append(out, l...)
				return append(out, make(Row, len(o.rightT.Cols))...), nil
			}
			o.cur = l
			o.matches = idxs
			o.ri = 0
		}
		if o.ri >= len(o.matches) {
			o.cur = nil
			continue
		}
		i := o.matches[o.ri]
		o.ri++
		if o.kind == "right" || o.kind == "full" {
			o.matched[i] = true
		}
		return append(append(Row(nil), o.cur...), o.rightRows[i]...), nil
	}
}

// ---------- group by / aggregates ----------

type groupOp struct {
	in     operator
	inEnv  *env
	groups []ColRef
	aggs   []Expr
	out    []Row
	i      int
}

func (o *groupOp) Open() error {
	if err := o.in.Open(); err != nil {
		return err
	}
	gIdx := make([]int, len(o.groups))
	for i, c := range o.groups {
		idx, err := o.inEnv.resolve(c)
		if err != nil {
			return err
		}
		gIdx[i] = idx
	}
	type acc struct {
		key   Row
		count int64
		vals  []*aggState
	}
	groups := map[string]*acc{}
	var order []string
	for {
		row, err := o.in.Next()
		if err != nil {
			return err
		}
		if row == nil {
			break
		}
		key := make(Row, len(gIdx))
		var kb strings.Builder
		for i, idx := range gIdx {
			key[i] = row[idx]
			kb.WriteString(keyString(row[idx]))
			kb.WriteByte(0)
		}
		a, ok := groups[kb.String()]
		if !ok {
			a = &acc{key: key, vals: make([]*aggState, len(o.aggs))}
			for i, ag := range o.aggs {
				a.vals[i] = newAggState(ag.(Func))
			}
			groups[kb.String()] = a
			order = append(order, kb.String())
		}
		for i, ag := range o.aggs {
			f := ag.(Func)
			var v Value
			if !f.Star {
				idx, err := o.inEnv.resolve(f.Arg.(ColRef))
				if err != nil {
					return err
				}
				v = row[idx]
			}
			a.vals[i].update(f, v)
		}
		a.count++
	}
	if len(o.groups) == 0 && len(order) == 0 {
		// SQL: a global aggregate over an empty input still yields one row
		// (COUNT(*) = 0, SUM = NULL, ...).
		a := &acc{vals: make([]*aggState, len(o.aggs))}
		for i, ag := range o.aggs {
			a.vals[i] = newAggState(ag.(Func))
		}
		groups[""] = a
		order = []string{""}
	}
	for _, k := range order {
		a := groups[k]
		out := make(Row, 0, len(a.key)+len(o.aggs))
		out = append(out, a.key...)
		for i, s := range a.vals {
			f := o.aggs[i].(Func)
			out = append(out, s.final(f))
		}
		o.out = append(o.out, out)
	}
	o.i = 0
	return nil
}

func (o *groupOp) Next() (Row, error) {
	if o.i >= len(o.out) {
		return nil, nil
	}
	r := o.out[o.i]
	o.i++
	return r, nil
}

func (o *groupOp) Close() error { return o.in.Close() }
func (o *groupOp) children() []operator {
	return []operator{o.in}
}
func (o *groupOp) describe() string {
	if len(o.groups) == 0 {
		return "Aggregate(global)"
	}
	var names []string
	for _, c := range o.groups {
		names = append(names, exprString(c))
	}
	return "HashAggregate(GROUP BY " + strings.Join(names, ", ") + ")"
}

// aggState accumulates one aggregate.
type aggState struct {
	count int64
	sum   int64
	minV  Value
	maxV  Value
}

func newAggState(f Func) *aggState { _ = f; return &aggState{} }

func (s *aggState) update(f Func, v Value) {
	if f.Star {
		s.count++
		return
	}
	if v == nil {
		return
	}
	s.count++
	if n, ok := v.(int64); ok {
		s.sum += n
	}
	if s.minV == nil {
		s.minV = v
	} else if c, err := compare(v, s.minV); err == nil && c < 0 {
		s.minV = v
	}
	if s.maxV == nil {
		s.maxV = v
	} else if c, err := compare(v, s.maxV); err == nil && c > 0 {
		s.maxV = v
	}
}

func (s *aggState) final(f Func) Value {
	switch f.Name {
	case "COUNT":
		return s.count
	case "SUM":
		return s.sum
	case "MIN":
		return s.minV
	case "MAX":
		return s.maxV
	case "AVG":
		if s.count == 0 {
			return nil
		}
		return s.sum / s.count
	}
	return nil
}

// ---------- sort ----------

type sortOp struct {
	in   operator
	keys []Expr
	env  *env
	desc []bool
	rows []Row
	i    int
}

func (o *sortOp) Open() error {
	if err := o.in.Open(); err != nil {
		return err
	}
	type keyed struct {
		keys []Value
		row  Row
	}
	keyedRows := []keyed{}
	for {
		row, err := o.in.Next()
		if err != nil {
			return err
		}
		if row == nil {
			break
		}
		k := keyed{row: row, keys: make([]Value, len(o.keys))}
		for i, e := range o.keys {
			v, err := eval(e, o.env, row)
			if err != nil {
				return err
			}
			k.keys[i] = v
		}
		keyedRows = append(keyedRows, k)
	}
	sort.SliceStable(keyedRows, func(a, b int) bool {
		for i, ka := range keyedRows[a].keys {
			kb := keyedRows[b].keys[i]
			if ka == nil || kb == nil {
				continue
			}
			c, err := compare(ka, kb)
			if err != nil || c == 0 {
				continue
			}
			if o.desc[i] {
				return c > 0
			}
			return c < 0
		}
		return false
	})
	o.rows = o.rows[:0]
	for _, k := range keyedRows {
		o.rows = append(o.rows, k.row)
	}
	o.i = 0
	return nil
}

func (o *sortOp) Next() (Row, error) {
	if o.i >= len(o.rows) {
		return nil, nil
	}
	r := o.rows[o.i]
	o.i++
	return r, nil
}

func (o *sortOp) Close() error { return o.in.Close() }
func (o *sortOp) children() []operator {
	return []operator{o.in}
}
func (o *sortOp) describe() string {
	var names []string
	for i, k := range o.keys {
		s := exprString(k)
		if o.desc[i] {
			s += " DESC"
		}
		names = append(names, s)
	}
	return "Sort(" + strings.Join(names, ", ") + ")"
}

// ---------- limit ----------

type limitOp struct {
	in   operator
	n    int64
	seen int64
}

func (o *limitOp) Open() error          { return o.in.Open() }
func (o *limitOp) Close() error         { return o.in.Close() }
func (o *limitOp) children() []operator { return []operator{o.in} }
func (o *limitOp) describe() string     { return fmt.Sprintf("Limit(%d)", o.n) }

func (o *limitOp) Next() (Row, error) {
	if o.seen >= o.n {
		return nil, nil
	}
	row, err := o.in.Next()
	if err != nil || row == nil {
		return nil, err
	}
	o.seen++
	return row, nil
}

// ---------- projection ----------

type projectOp struct {
	in    operator
	env   *env
	items []SelectItem
}

func (o *projectOp) Open() error  { return o.in.Open() }
func (o *projectOp) Close() error { return o.in.Close() }
func (o *projectOp) children() []operator {
	return []operator{o.in}
}
func (o *projectOp) describe() string {
	var names []string
	for _, it := range o.items {
		if it.Star {
			names = append(names, "*")
		} else {
			names = append(names, exprString(it.E))
		}
	}
	return "Project(" + strings.Join(names, ", ") + ")"
}

func (o *projectOp) Next() (Row, error) {
	row, err := o.in.Next()
	if err != nil || row == nil {
		return nil, err
	}
	out := make(Row, 0, len(o.items))
	for _, it := range o.items {
		if it.Star {
			out = append(out, row...)
			continue
		}
		v, err := eval(it.E, o.env, row)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
