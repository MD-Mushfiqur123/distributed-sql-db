package sql

import (
	"fmt"
	"strings"
)

// env resolves column references across one or more tables laid out in a
// combined row: unqualified names must be unambiguous, qualified names use
// the table alias.
type env struct {
	byName map[string]int
	byQual map[string]int
	width  int
}

func newEnv() *env {
	return &env{byName: map[string]int{}, byQual: map[string]int{}}
}

func singleEnv(t *Table, alias string) *env {
	e := newEnv()
	e.addTable(alias, t)
	return e
}

func (e *env) addTable(alias string, t *Table) {
	for _, c := range t.Cols {
		name := strings.ToLower(c.Name)
		if _, dup := e.byName[name]; dup {
			e.byName[name] = -1 // ambiguous until qualified
		} else {
			e.byName[name] = e.width
		}
		e.byQual[strings.ToLower(alias)+"."+name] = e.width
		e.width++
	}
}

func (e *env) resolve(r ColRef) (int, error) {
	if r.Table != "" {
		i, ok := e.byQual[strings.ToLower(r.Table)+"."+strings.ToLower(r.Col)]
		if !ok {
			return 0, fmt.Errorf("sql: unknown column %s.%s", r.Table, r.Col)
		}
		return i, nil
	}
	i, ok := e.byName[strings.ToLower(r.Col)]
	if !ok {
		return 0, fmt.Errorf("sql: unknown column %q", r.Col)
	}
	if i < 0 {
		return 0, fmt.Errorf("sql: ambiguous column %q (qualify it)", r.Col)
	}
	return i, nil
}

func evalConst(e Expr) (Value, error) {
	switch x := e.(type) {
	case Lit:
		return x.V, nil
	case UnaryOp:
		if x.Op == "-" {
			v, err := evalConst(x.E)
			if err != nil {
				return nil, err
			}
			if n, ok := v.(int64); ok {
				return -n, nil
			}
		}
	}
	return nil, fmt.Errorf("sql: expression must be a constant here")
}

// coerce adapts a literal to a column type.
func coerce(v Value, typ string) (Value, error) {
	if v == nil {
		return nil, nil
	}
	switch typ {
	case "INT":
		if n, ok := v.(int64); ok {
			return n, nil
		}
		return nil, fmt.Errorf("sql: %v is not an INT", v)
	case "TEXT":
		if s, ok := v.(string); ok {
			return s, nil
		}
		return nil, fmt.Errorf("sql: %v is not TEXT", v)
	case "BOOL":
		if b, ok := v.(bool); ok {
			return b, nil
		}
		return nil, fmt.Errorf("sql: %v is not BOOL", v)
	}
	return nil, fmt.Errorf("sql: unknown type %q", typ)
}

// eval evaluates an expression against a row under env.
func eval(e Expr, env *env, row Row) (Value, error) {
	switch x := e.(type) {
	case Lit:
		return x.V, nil
	case ColRef:
		i, err := env.resolve(x)
		if err != nil {
			return nil, err
		}
		return row[i], nil
	case UnaryOp:
		v, err := eval(x.E, env, row)
		if err != nil {
			return nil, err
		}
		switch x.Op {
		case "NOT":
			if v == nil {
				return nil, nil
			}
			if b, ok := v.(bool); ok {
				return !b, nil
			}
			return nil, fmt.Errorf("sql: NOT requires BOOL, got %v", v)
		case "-":
			if n, ok := v.(int64); ok {
				return -n, nil
			}
			return nil, fmt.Errorf("sql: unary - requires INT, got %v", v)
		case "ISNULL":
			return v == nil, nil
		case "ISNOTNULL":
			return v != nil, nil
		}
	case InPred:
		if x.Vals == nil {
			return nil, fmt.Errorf("sql: subquery IN is not supported here (uncorrelated WHERE/HAVING only)")
		}
		xv, err := eval(x.E, env, row)
		if err != nil {
			return nil, err
		}
		r, err := evalIn(xv, x.Vals)
		if err != nil {
			return nil, err
		}
		if x.Negated {
			if r == nil {
				return nil, nil
			}
			return !r.(bool), nil
		}
		return r, nil
	case SubqueryExpr, ExistsPred:
		return nil, fmt.Errorf("sql: subqueries are supported in top-level WHERE/HAVING only")
	case BinOp:
		l, err := eval(x.L, env, row)
		if err != nil {
			return nil, err
		}
		r, err := eval(x.R, env, row)
		if err != nil {
			return nil, err
		}
		return evalBin(x.Op, l, r)
	}
	return nil, fmt.Errorf("sql: cannot evaluate expression %T", e)
}

// evalBool implements SQL three-valued logic for predicates: UNKNOWN (NULL)
// does not satisfy a filter.
func evalBool(e Expr, env *env, row Row) (bool, error) {
	v, err := eval(e, env, row)
	if err != nil {
		return false, err
	}
	if v == nil {
		return false, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("sql: WHERE must be boolean, got %v", v)
	}
	return b, nil
}

func evalBin(op string, l, r Value) (Value, error) {
	switch op {
	case "AND", "OR":
		lb, lok := l.(bool)
		rb, rok := r.(bool)
		if (l != nil && !lok) || (r != nil && !rok) {
			return nil, fmt.Errorf("sql: %s requires BOOL operands", op)
		}
		if op == "AND" {
			if lok && !lb {
				return false, nil
			}
			if rok && !rb {
				return false, nil
			}
			if !lok || !rok {
				return nil, nil
			}
			return true, nil
		}
		if lok && lb {
			return true, nil
		}
		if rok && rb {
			return true, nil
		}
		if !lok || !rok {
			return nil, nil
		}
		return false, nil
	}
	if l == nil || r == nil {
		return nil, nil
	}
	switch op {
	case "=", "!=", "<", ">", "<=", ">=":
		c, err := compare(l, r)
		if err != nil {
			return nil, err
		}
		switch op {
		case "=":
			return c == 0, nil
		case "!=":
			return c != 0, nil
		case "<":
			return c < 0, nil
		case ">":
			return c > 0, nil
		case "<=":
			return c <= 0, nil
		case ">=":
			return c >= 0, nil
		}
	case "+", "-", "*", "/":
		ln, lok := l.(int64)
		rn, rok := r.(int64)
		if !lok || !rok {
			return nil, fmt.Errorf("sql: %s requires INT operands", op)
		}
		switch op {
		case "+":
			return ln + rn, nil
		case "-":
			return ln - rn, nil
		case "*":
			return ln * rn, nil
		case "/":
			if rn == 0 {
				return nil, fmt.Errorf("sql: division by zero")
			}
			return ln / rn, nil
		}
	}
	return nil, fmt.Errorf("sql: unsupported operator %q", op)
}

// compare orders two non-nil values of the same type.
func compare(a, b Value) (int, error) {
	switch x := a.(type) {
	case int64:
		if y, ok := b.(int64); ok {
			switch {
			case x < y:
				return -1, nil
			case x > y:
				return 1, nil
			}
			return 0, nil
		}
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y), nil
		}
	case bool:
		if y, ok := b.(bool); ok {
			switch {
			case !x && y:
				return -1, nil
			case x && !y:
				return 1, nil
			}
			return 0, nil
		}
	}
	return 0, fmt.Errorf("sql: cannot compare %T with %T", a, b)
}

// formatValue renders a value for display.
func formatValue(v Value) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(x)
	}
}

// exprString canonicalizes an expression (used to name aggregate outputs).
func exprString(e Expr) string {
	switch x := e.(type) {
	case Lit:
		return formatValue(x.V)
	case ColRef:
		if x.Table != "" {
			return x.Table + "." + x.Col
		}
		return x.Col
	case Func:
		if x.Star {
			return "COUNT(*)"
		}
		return x.Name + "(" + exprString(x.Arg) + ")"
	case BinOp:
		return "(" + exprString(x.L) + " " + x.Op + " " + exprString(x.R) + ")"
	case UnaryOp:
		if x.Op == "ISNULL" {
			return "(" + exprString(x.E) + " IS NULL)"
		}
		if x.Op == "ISNOTNULL" {
			return "(" + exprString(x.E) + " IS NOT NULL)"
		}
		return "(" + x.Op + exprString(x.E) + ")"
	case SubqueryExpr, ExistsPred:
		return "(subquery)"
	case InPred:
		neg := ""
		if x.Negated {
			neg = "NOT "
		}
		return "(" + exprString(x.E) + " " + neg + "IN (...)"
	}
	return "?"
}
