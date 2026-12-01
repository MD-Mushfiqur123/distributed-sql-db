package sql

import (
	"fmt"
	"strconv"
	"strings"
)

type parser struct {
	toks []token
	i    int
}

// Parse parses one statement (a trailing semicolon is optional).
func Parse(src string) (Stmt, error) {
	toks, err := tokenize(src)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	s, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	p.accept(";")
	if p.cur().kind != tokEOF {
		return nil, fmt.Errorf("sql: unexpected trailing input at %d: %q", p.cur().pos, p.cur().val)
	}
	return s, nil
}

func (p *parser) cur() token  { return p.toks[p.i] }
func (p *parser) next() token { t := p.toks[p.i]; p.i++; return t }

func (p *parser) accept(sym string) bool {
	t := p.cur()
	if (t.kind == tokSym || t.kind == tokIdent) && strings.EqualFold(t.val, sym) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expect(sym string) error {
	if !p.accept(sym) {
		return fmt.Errorf("sql: expected %q at %d, got %q", sym, p.cur().pos, p.cur().val)
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.cur()
	if t.kind != tokIdent {
		return "", fmt.Errorf("sql: expected identifier at %d, got %q", t.pos, t.val)
	}
	p.i++
	return t.val, nil
}

func (p *parser) parseStmt() (Stmt, error) {
	t := p.cur()
	if t.kind != tokIdent {
		return nil, fmt.Errorf("sql: expected statement at %d", t.pos)
	}
	switch strings.ToUpper(t.val) {
	case "SELECT":
		return p.parseSelect()
	case "INSERT":
		return p.parseInsert()
	case "UPDATE":
		return p.parseUpdate()
	case "DELETE":
		return p.parseDelete()
	case "CREATE":
		return p.parseCreate()
	case "DROP":
		return p.parseDrop()
	case "ANALYZE":
		return p.parseAnalyze()
	}
	return nil, fmt.Errorf("sql: unsupported statement %q", t.val)
}

// parseAnalyze parses `ANALYZE [TABLE] <name>` — a full stats refresh.
func (p *parser) parseAnalyze() (Stmt, error) {
	if err := p.expect("ANALYZE"); err != nil {
		return nil, err
	}
	p.accept("TABLE")
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	return &AnalyzeStmt{Table: name}, nil
}

// parseSubquery parses `( SELECT … )` after the open paren is already
// consumed.
func (p *parser) parseSubquery() (*SelectStmt, error) {
	if t := p.cur(); t.kind != tokIdent || !strings.EqualFold(t.val, "SELECT") {
		return nil, fmt.Errorf("sql: expected SELECT in subquery at %d, got %q", t.pos, t.val)
	}
	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	return sel.(*SelectStmt), nil
}

func (p *parser) parseSelect() (Stmt, error) {
	if err := p.expect("SELECT"); err != nil {
		return nil, err
	}
	s := &SelectStmt{}
	for {
		if p.accept("*") {
			s.Items = append(s.Items, SelectItem{Star: true})
		} else {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			item := SelectItem{E: e}
			if p.accept("AS") {
				a, err := p.ident()
				if err != nil {
					return nil, err
				}
				item.Alias = a
			}
			s.Items = append(s.Items, item)
		}
		if !p.accept(",") {
			break
		}
	}
	if err := p.expect("FROM"); err != nil {
		return nil, err
	}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	s.From = tbl
	if p.accept("AS") {
		a, err := p.ident()
		if err != nil {
			return nil, err
		}
		s.Alias = a
	} else if p.cur().kind == tokIdent && !isKeyword(p.cur().val) {
		s.Alias = p.next().val
	}
	for {
		kind := "inner"
		if p.accept("LEFT") {
			kind = "left"
			p.accept("OUTER")
		} else if p.accept("RIGHT") {
			kind = "right"
			p.accept("OUTER")
		} else if p.accept("FULL") {
			kind = "full"
			p.accept("OUTER")
		} else {
			p.accept("INNER")
		}
		if !p.accept("JOIN") {
			if kind != "inner" {
				return nil, fmt.Errorf("sql: expected JOIN at %d, got %q", p.cur().pos, p.cur().val)
			}
			break
		}
		j := Join{Kind: kind}
		j.Table, err = p.ident()
		if err != nil {
			return nil, err
		}
		if p.accept("AS") {
			j.Alias, err = p.ident()
		} else if p.cur().kind == tokIdent && !isKeyword(p.cur().val) {
			j.Alias = p.next().val
		}
		if err != nil {
			return nil, err
		}
		if err := p.expect("ON"); err != nil {
			return nil, err
		}
		on, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		j.On = on
		l, r, ok := equiCols(on)
		j.OnCols = [2]ColRef{l, r}
		j.Equi = ok
		s.Joins = append(s.Joins, j)
	}
	if p.accept("WHERE") {
		s.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	if p.accept("GROUP") {
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		for {
			c, err := p.parseColRef()
			if err != nil {
				return nil, err
			}
			s.GroupBy = append(s.GroupBy, c)
			if !p.accept(",") {
				break
			}
		}
	}
	if p.accept("HAVING") {
		s.Having, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	if p.accept("ORDER") {
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			it := OrderItem{E: e}
			if p.accept("DESC") {
				it.Desc = true
			} else {
				p.accept("ASC")
			}
			s.OrderBy = append(s.OrderBy, it)
			if !p.accept(",") {
				break
			}
		}
	}
	if p.accept("LIMIT") {
		t := p.next()
		if t.kind != tokNumber {
			return nil, fmt.Errorf("sql: LIMIT expects a number at %d", t.pos)
		}
		n, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, err
		}
		s.Limit = &n
	}
	return s, nil
}

func isKeyword(w string) bool {
	switch strings.ToUpper(w) {
	case "JOIN", "ON", "WHERE", "GROUP", "ORDER", "LIMIT", "AS", "BY", "AND", "OR", "HAVING", "DESC", "ASC", "INDEX", "UNIQUE", "LEFT", "RIGHT", "OUTER", "INNER", "FULL", "IN", "EXISTS":
		return true
	}
	return false
}

func (p *parser) parseColRef() (ColRef, error) {
	c, err := p.ident()
	if err != nil {
		return ColRef{}, err
	}
	if p.accept(".") {
		d, err := p.ident()
		if err != nil {
			return ColRef{}, err
		}
		return ColRef{Table: c, Col: d}, nil
	}
	return ColRef{Col: c}, nil
}

func (p *parser) parseInsert() (Stmt, error) {
	if err := p.expect("INSERT"); err != nil {
		return nil, err
	}
	if err := p.expect("INTO"); err != nil {
		return nil, err
	}
	s := &InsertStmt{}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	s.Table = tbl
	if err := p.expect("("); err != nil {
		return nil, err
	}
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		s.Columns = append(s.Columns, c)
		if !p.accept(",") {
			break
		}
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	if p.accept("SELECT") {
		p.i--
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		s.Select = sel.(*SelectStmt)
		return s, nil
	}
	if err := p.expect("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expect("("); err != nil {
			return nil, err
		}
		var row []Expr
		for {
			e, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if !p.accept(",") {
				break
			}
		}
		if err := p.expect(")"); err != nil {
			return nil, err
		}
		s.Rows = append(s.Rows, row)
		if !p.accept(",") {
			break
		}
	}
	return s, nil
}

func (p *parser) parseUpdate() (Stmt, error) {
	if err := p.expect("UPDATE"); err != nil {
		return nil, err
	}
	s := &UpdateStmt{}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	s.Table = tbl
	if err := p.expect("SET"); err != nil {
		return nil, err
	}
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect("="); err != nil {
			return nil, err
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		s.Set = append(s.Set, SetClause{Col: c, E: e})
		if !p.accept(",") {
			break
		}
	}
	if p.accept("WHERE") {
		s.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) parseDelete() (Stmt, error) {
	if err := p.expect("DELETE"); err != nil {
		return nil, err
	}
	if err := p.expect("FROM"); err != nil {
		return nil, err
	}
	s := &DeleteStmt{}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	s.Table = tbl
	if p.accept("WHERE") {
		s.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) parseCreate() (Stmt, error) {
	if err := p.expect("CREATE"); err != nil {
		return nil, err
	}
	if p.accept("UNIQUE") {
		if err := p.expect("INDEX"); err != nil {
			return nil, err
		}
		return p.parseCreateIndex(true)
	}
	if p.accept("INDEX") {
		return p.parseCreateIndex(false)
	}
	if err := p.expect("TABLE"); err != nil {
		return nil, err
	}
	s := &CreateStmt{}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	s.Table = tbl
	if err := p.expect("("); err != nil {
		return nil, err
	}
	for {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		typ, err := p.ident()
		if err != nil {
			return nil, err
		}
		typ = strings.ToUpper(typ)
		if typ != "INT" && typ != "TEXT" && typ != "BOOL" {
			return nil, fmt.Errorf("sql: unsupported type %q", typ)
		}
		def := ColDef{Name: name, Type: typ}
		if p.accept("PRIMARY") {
			if err := p.expect("KEY"); err != nil {
				return nil, err
			}
			def.PK = true
		}
		s.Cols = append(s.Cols, def)
		if !p.accept(",") {
			break
		}
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	return s, nil
}

// parseCreateIndex parses INDEX name ON table(col) — UNIQUE was consumed.
func (p *parser) parseCreateIndex(unique bool) (Stmt, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expect("ON"); err != nil {
		return nil, err
	}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expect("("); err != nil {
		return nil, err
	}
	var cols []string
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		cols = append(cols, c)
		if !p.accept(",") {
			break
		}
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	return &CreateIndexStmt{Name: name, Table: tbl, Cols: cols, Unique: unique}, nil
}

func (p *parser) parseDrop() (Stmt, error) {
	if err := p.expect("DROP"); err != nil {
		return nil, err
	}
	if p.accept("INDEX") {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect("ON"); err != nil {
			return nil, err
		}
		tbl, err := p.ident()
		if err != nil {
			return nil, err
		}
		return &DropIndexStmt{Name: name, Table: tbl}, nil
	}
	if err := p.expect("TABLE"); err != nil {
		return nil, err
	}
	tbl, err := p.ident()
	if err != nil {
		return nil, err
	}
	return &DropStmt{Table: tbl}, nil
}

// operand: literal | column ref | aggregate func | ( expr )
func (p *parser) parseOperand() (Expr, error) {
	t := p.cur()
	switch {
	case t.kind == tokNumber:
		p.i++
		n, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("sql: bad number %q", t.val)
		}
		return Lit{V: n}, nil
	case t.kind == tokString:
		p.i++
		return Lit{V: t.val}, nil
	case t.kind == tokIdent:
		switch strings.ToUpper(t.val) {
		case "EXISTS":
			p.i++
			if err := p.expect("("); err != nil {
				return nil, err
			}
			sel, err := p.parseSubquery()
			if err != nil {
				return nil, err
			}
			return ExistsPred{Sel: sel}, p.expect(")")
		case "NULL":
			p.i++
			return Lit{V: nil}, nil
		case "TRUE":
			p.i++
			return Lit{V: true}, nil
		case "FALSE":
			p.i++
			return Lit{V: false}, nil
		case "COUNT", "SUM", "MIN", "MAX", "AVG":
			name := strings.ToUpper(p.next().val)
			if err := p.expect("("); err != nil {
				return nil, err
			}
			f := Func{Name: name}
			if name == "COUNT" && p.accept("*") {
				f.Star = true
			} else {
				arg, err := p.parseOperand()
				if err != nil {
					return nil, err
				}
				f.Arg = arg
			}
			if err := p.expect(")"); err != nil {
				return nil, err
			}
			return f, nil
		}
		return p.parseColRef()
	case t.kind == tokSym && t.val == "(":
		p.i++
		if t := p.cur(); t.kind == tokIdent && strings.EqualFold(t.val, "SELECT") {
			sel, err := p.parseSubquery()
			if err != nil {
				return nil, err
			}
			return SubqueryExpr{Sel: sel}, p.expect(")")
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		return e, p.expect(")")
	case t.kind == tokSym && t.val == "-":
		p.i++
		e, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		return UnaryOp{Op: "-", E: e}, nil
	}
	return nil, fmt.Errorf("sql: expected operand at %d, got %q", t.pos, t.val)
}

// expr: operand { binop operand } with AND/OR lowest precedence.
func (p *parser) parseExpr() (Expr, error) {
	l, err := p.parseCmp()
	if err != nil {
		return nil, err
	}
	for {
		t := p.cur()
		if t.kind == tokIdent && (strings.EqualFold(t.val, "AND") || strings.EqualFold(t.val, "OR")) {
			op := strings.ToUpper(p.next().val)
			r, err := p.parseCmp()
			if err != nil {
				return nil, err
			}
			l = BinOp{Op: op, L: l, R: r}
			continue
		}
		return l, nil
	}
}

func (p *parser) parseCmp() (Expr, error) {
	if t := p.cur(); t.kind == tokIdent && strings.EqualFold(t.val, "NOT") {
		p.next()
		e, err := p.parseCmp()
		if err != nil {
			return nil, err
		}
		return UnaryOp{Op: "NOT", E: e}, nil
	}
	l, err := p.parseArith()
	if err != nil {
		return nil, err
	}
	if p.accept("IS") {
		neg := p.accept("NOT")
		if err := p.expect("NULL"); err != nil {
			return nil, err
		}
		if neg {
			return UnaryOp{Op: "ISNOTNULL", E: l}, nil
		}
		return UnaryOp{Op: "ISNULL", E: l}, nil
	}
	neg := p.accept("NOT")
	if neg || p.accept("IN") {
		if neg {
			if err := p.expect("IN"); err != nil {
				return nil, err
			}
		}
		if err := p.expect("("); err != nil {
			return nil, err
		}
		in := InPred{E: l, Negated: neg}
		if t := p.cur(); t.kind == tokIdent && strings.EqualFold(t.val, "SELECT") {
			sel, err := p.parseSubquery()
			if err != nil {
				return nil, err
			}
			in.Sub = sel
		} else {
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				in.Lits = append(in.Lits, e)
				if !p.accept(",") {
					break
				}
			}
		}
		return in, p.expect(")")
	}
	t := p.cur()
	if t.kind == tokSym {
		switch t.val {
		case "=", "!=", "<>", "<", ">", "<=", ">=":
			op := t.val
			if op == "<>" {
				op = "!="
			}
			p.i++
			r, err := p.parseArith()
			if err != nil {
				return nil, err
			}
			return BinOp{Op: op, L: l, R: r}, nil
		}
	}
	return l, nil
}

func (p *parser) parseArith() (Expr, error) {
	l, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	for {
		t := p.cur()
		if t.kind == tokSym && (t.val == "+" || t.val == "-" || t.val == "*" || t.val == "/") {
			op := p.next().val
			r, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			l = BinOp{Op: op, L: l, R: r}
			continue
		}
		return l, nil
	}
}

// equiCols extracts (left, right) column refs from a single col=col condition.
func equiCols(e Expr) (ColRef, ColRef, bool) {
	b, ok := e.(BinOp)
	if !ok || b.Op != "=" {
		return ColRef{}, ColRef{}, false
	}
	l, lok := b.L.(ColRef)
	r, rok := b.R.(ColRef)
	return l, r, lok && rok
}
