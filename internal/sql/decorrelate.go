package sql

import (
	"fmt"
	"strings"
)

// Correlated-subquery unnesting (Neumann & Kemper, "Unnesting Arbitrary
// Queries", BTW 2015): a correlated EXISTS / [NOT] IN (SELECT ...) in a
// top-level AND position of WHERE is rewritten into a hash SEMI or ANTI
// join between the outer row and the subquery's table. The dependent-join
// trap — re-executing the subquery once per outer row — never happens: the
// subquery's table is scanned once into a hash table of key tuples, and the
// outer side probes it.
//
// Supported shape (the dependent-join unit the paper's §2 works through):
//
//	EXISTS (SELECT ... FROM t WHERE <t.col = outer.col> AND <t.col op lit>)
//	outer.col [NOT] IN (SELECT t.col FROM t WHERE <correlations and filters>)
//
// with any number of col = col correlation equalities, arbitrary literal
// filters inside the subquery, and optional unqualified outer references.
// NOT IN keeps SQL's three-valued semantics (a NULL in the subquery's value
// column makes the whole predicate UNKNOWN → no rows). Anything else —
// scalar correlated subqueries, non-equi correlations, nested subqueries —
// is rejected with an explicit message rather than silently mis-executing.

// semiSpec is one decorrelated predicate awaiting its semi/anti join.
type semiSpec struct {
	anti      bool
	notIn     bool
	subT      *Table
	subE      *env
	subFilter Expr
	outerKey  []Expr
	innerKey  []ColRef
}

// decorrelate extracts the supported correlated predicates from s.Where
// (mutating it to the residual conjuncts) and returns one semiSpec per
// extracted predicate. Callers hold e.mu.RLock (planSelect).
func (e *Engine) decorrelate(s *SelectStmt) ([]semiSpec, error) {
	for i := range s.Items {
		if hasSubquery(s.Items[i].E) {
			return nil, fmt.Errorf("sql: correlated subqueries are supported as top-level WHERE predicates (EXISTS / [NOT] IN) only")
		}
	}
	if s.Having != nil && hasSubquery(s.Having) {
		return nil, fmt.Errorf("sql: correlated subqueries are supported as top-level WHERE predicates (EXISTS / [NOT] IN) only")
	}
	cjs := conjunctsOf(s.Where)
	if len(cjs) == 0 {
		return nil, nil
	}
	outerEnv, err := e.probeEnv(s)
	if err != nil {
		return nil, err
	}
	var specs []semiSpec
	kept := make([]Expr, 0, len(cjs))
	for _, c := range cjs {
		sp, handled, err := e.semiSpecFor(c, outerEnv)
		if err != nil {
			return nil, err
		}
		if handled {
			specs = append(specs, sp)
			continue
		}
		if hasSubquery(c) {
			return nil, fmt.Errorf("sql: correlated subqueries are supported as top-level AND predicates only (not inside OR / expressions)")
		}
		kept = append(kept, c)
	}
	s.Where = andJoin(kept)
	return specs, nil
}

// semiSpecFor turns one WHERE conjunct into a semiSpec. handled=false leaves
// the conjunct in place (uncorrelated subqueries were already folded; plain
// predicates pass through).
func (e *Engine) semiSpecFor(c Expr, outerEnv *env) (semiSpec, bool, error) {
	neg := false
	for {
		u, ok := c.(UnaryOp)
		if !ok || u.Op != "NOT" {
			break
		}
		neg = !neg
		c = u.E
	}
	var sub *SelectStmt
	notIn := false
	switch v := c.(type) {
	case ExistsPred:
		sub = v.Sel
	case InPred:
		if v.Sub == nil {
			return semiSpec{}, false, nil
		}
		sub = v.Sub
		if v.Negated {
			neg = true
		}
		notIn = neg
	case SubqueryExpr:
		return semiSpec{}, false, fmt.Errorf("sql: correlated scalar subqueries are not supported")
	default:
		return semiSpec{}, false, nil
	}
	if len(sub.Joins) > 0 || len(sub.GroupBy) > 0 || sub.Having != nil || sub.Limit != nil || len(sub.OrderBy) > 0 {
		return semiSpec{}, false, fmt.Errorf("sql: unsupported correlated subquery: single-table SELECT without GROUP BY / HAVING / ORDER BY / LIMIT required")
	}
	if hasSubquery(sub.Where) {
		return semiSpec{}, false, fmt.Errorf("sql: nested subqueries inside a correlated subquery are not supported")
	}
	if _, isPred := c.(InPred); isPred && len(sub.Items) != 1 {
		return semiSpec{}, false, fmt.Errorf("sql: IN subquery must return 1 column, got %d", len(sub.Items))
	}
	subT, err := e.schema(sub.From)
	if err != nil {
		return semiSpec{}, false, err
	}
	subAlias := sub.Alias
	if subAlias == "" {
		subAlias = sub.From
	}
	subE := singleEnv(subT, subAlias)

	spec := semiSpec{anti: neg, notIn: notIn && neg, subT: subT, subE: subE}
	var filterCjs []Expr
	for _, sc := range conjunctsOf(sub.Where) {
		outerRef, innerRef, pair, isPair := e.splitEqui(sc, subE, outerEnv)
		if isPair {
			spec.outerKey = append(spec.outerKey, outerRef)
			spec.innerKey = append(spec.innerKey, innerRef)
			continue
		}
		if pair {
			return semiSpec{}, false, fmt.Errorf("sql: unsupported correlation in subquery: only col = col equality is decorrelated")
		}
		if referencesOuter(sc, subE, outerEnv) {
			return semiSpec{}, false, fmt.Errorf("sql: unsupported correlation in subquery: only col = col equality is decorrelated")
		}
		filterCjs = append(filterCjs, sc)
	}
	if ip, ok := c.(InPred); ok {
		probe, isCol := ip.E.(ColRef)
		if !isCol {
			return semiSpec{}, false, fmt.Errorf("sql: correlated IN requires a plain column on the left side")
		}
		val, isCol := sub.Items[0].E.(ColRef)
		if !isCol {
			return semiSpec{}, false, fmt.Errorf("sql: correlated IN requires the subquery to project a plain column")
		}
		spec.outerKey = append(spec.outerKey, probe)
		spec.innerKey = append(spec.innerKey, val)
	}
	if len(spec.outerKey) == 0 {
		return semiSpec{}, false, nil
	}
	spec.subFilter = andJoin(filterCjs)
	return spec, true, nil
}

// splitEqui classifies one subquery conjunct: when it is `col = col` with
// one side in the subquery's scope and the other in the outer scope, it
// returns the (outer, inner) pair. pair=true with isPair=false means the
// conjunct mixes scopes in an unsupported way.
func (e *Engine) splitEqui(sc Expr, subE, outerEnv *env) (outer Expr, inner ColRef, pair, isPair bool) {
	b, ok := sc.(BinOp)
	if !ok || b.Op != "=" {
		return nil, ColRef{}, false, false
	}
	lref, lok := b.L.(ColRef)
	rref, rok := b.R.(ColRef)
	if !lok || !rok {
		if referencesOuter(sc, subE, outerEnv) {
			return nil, ColRef{}, true, false
		}
		return nil, ColRef{}, false, false
	}
	ls := sideOf(lref, subE, outerEnv)
	rs := sideOf(rref, subE, outerEnv)
	switch {
	case ls == "sub" && rs == "outer":
		return rref, lref, false, true
	case ls == "outer" && rs == "sub":
		return lref, rref, false, true
	case ls != rs && (ls == "outer" || rs == "outer"):
		return nil, ColRef{}, true, false
	}
	return nil, ColRef{}, false, false
}

// sideOf resolves one column reference against the inner (subquery) scope
// first — inner names shadow outer — then the outer scope.
func sideOf(r ColRef, subE, outerEnv *env) string {
	if _, err := subE.resolve(r); err == nil {
		return "sub"
	}
	if _, err := outerEnv.resolve(r); err == nil {
		return "outer"
	}
	return ""
}

// referencesOuter reports whether any column in e resolves in the outer
// scope but not the subquery's own scope.
func referencesOuter(e Expr, subE, outerEnv *env) bool {
	isOuter := false
	var walk func(e Expr)
	walk = func(e Expr) {
		if isOuter || e == nil {
			return
		}
		switch x := e.(type) {
		case ColRef:
			if sideOf(x, subE, outerEnv) == "outer" {
				isOuter = true
			}
		case BinOp:
			walk(x.L)
			walk(x.R)
		case UnaryOp:
			walk(x.E)
		case Func:
			if !x.Star {
				walk(x.Arg)
			}
		}
	}
	walk(e)
	return isOuter
}

// probeEnv builds the outer statement's combined name space: every FROM
// table under its alias (the same env planSelect assembles).
func (e *Engine) probeEnv(s *SelectStmt) (*env, error) {
	base, err := e.schema(s.From)
	if err != nil {
		return nil, err
	}
	env := newEnv()
	alias := s.Alias
	if alias == "" {
		alias = s.From
	}
	env.addTable(alias, base)
	for _, j := range s.Joins {
		rt, err := e.schema(j.Table)
		if err != nil {
			return nil, err
		}
		ra := j.Alias
		if ra == "" {
			ra = j.Table
		}
		env.addTable(ra, rt)
	}
	return env, nil
}

func hasSubquery(e Expr) bool {
	switch x := e.(type) {
	case SubqueryExpr, ExistsPred:
		return true
	case InPred:
		return x.Sub != nil
	case BinOp:
		return hasSubquery(x.L) || hasSubquery(x.R)
	case UnaryOp:
		return hasSubquery(x.E)
	case Func:
		return !x.Star && hasSubquery(x.Arg)
	}
	return false
}

func conjunctsOf(e Expr) []Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(BinOp); ok && b.Op == "AND" {
		return append(conjunctsOf(b.L), conjunctsOf(b.R)...)
	}
	return []Expr{e}
}

func andJoin(cjs []Expr) Expr {
	if len(cjs) == 0 {
		return nil
	}
	out := cjs[0]
	for _, c := range cjs[1:] {
		out = BinOp{Op: "AND", L: out, R: c}
	}
	return out
}

// ---------- semi / anti join operator ----------

// semiJoinOp implements SEMI (and, with anti, ANTI) hash join: the
// subquery's table is the build side (scanned once), the outer plan the
// probe side; each outer row is emitted at most once, regardless of how
// many build rows match.
type semiJoinOp struct {
	e        *Engine
	left     operator
	subT     *Table
	subE     *env
	filter   Expr
	outerKey []Expr
	innerKey []ColRef
	resEnv   *env
	anti     bool
	notIn    bool
	out      []Row
	i        int
}

func (o *semiJoinOp) Open() error {
	if err := o.left.Open(); err != nil {
		return err
	}
	rows, err := o.e.scanTable(o.subT, o.filter, o.subE)
	if err != nil {
		return err
	}
	ik := make([]int, len(o.innerKey))
	for i, k := range o.innerKey {
		idx, rerr := o.subE.resolve(k)
		if rerr != nil {
			return rerr
		}
		ik[i] = idx
	}
	seen := map[string]bool{}
	nullInList := false
	for _, tr := range rows {
		var kb strings.Builder
		anyNull := false
		for _, idx := range ik {
			v := tr.row[idx]
			if v == nil {
				anyNull = true
				break
			}
			kb.WriteString(keyString(v))
			kb.WriteByte(0)
		}
		if anyNull {
			if o.notIn {
				nullInList = true
			}
			continue
		}
		seen[kb.String()] = true
	}
	for {
		row, err := o.left.Next()
		if err != nil {
			return err
		}
		if row == nil {
			break
		}
		var kb strings.Builder
		anyNull := false
		for _, ke := range o.outerKey {
			v, verr := eval(ke, o.resEnv, row)
			if verr != nil {
				return verr
			}
			if v == nil {
				anyNull = true
				break
			}
			kb.WriteString(keyString(v))
			kb.WriteByte(0)
		}
		match := !anyNull && seen[kb.String()]
		emit := (!o.anti && match) || (o.anti && !match && !(o.notIn && nullInList))
		if anyNull {
			emit = false
		}
		if emit {
			o.out = append(o.out, row)
		}
	}
	o.i = 0
	return nil
}

func (o *semiJoinOp) Next() (Row, error) {
	if o.i >= len(o.out) {
		return nil, nil
	}
	r := o.out[o.i]
	o.i++
	return r, nil
}

func (o *semiJoinOp) Close() error         { return o.left.Close() }
func (o *semiJoinOp) children() []operator { return []operator{o.left} }

func (o *semiJoinOp) describe() string {
	tag := "SemiJoin"
	if o.anti {
		tag = "AntiJoin"
	}
	var parts []string
	for i := range o.outerKey {
		parts = append(parts, exprString(o.outerKey[i])+" = "+o.subT.Name+"."+o.innerKey[i].Col)
	}
	s := tag + "(" + strings.Join(parts, ", ") + ")"
	if o.filter != nil {
		s += fmt.Sprintf(" [Filter(%s)]", exprString(o.filter))
	}
	return s
}
