package sql

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/vibe/distributed-sql-db/internal/mvcc"
)

// Table is a stored schema: ordered columns, one PRIMARY KEY.
type Table struct {
	Name string
	Cols []ColDef
}

// Engine is the SQL front end over the MVCC store. Tables live in the KV
// layer: schema under "c:<table>", rows under "t:<table>:<pk>" with the row
// serialized as a JSON array in schema column order.
type Engine struct {
	db  *mvcc.DB
	mu  sync.RWMutex
	tbl map[string]*Table
}

// Open creates a SQL engine over an MVCC store, loading persisted schemas.
func Open(db *mvcc.DB) (*Engine, error) {
	e := &Engine{db: db, tbl: map[string]*Table{}}
	prefix := "c:"
	lo := []byte(prefix)
	hi := incrementBytes(lo)
	err := db.ScanLatest(lo, hi, func(k, v []byte) bool {
		var t Table
		if json.Unmarshal(v, &t) == nil && t.Name == string(k[2:]) && len(t.Cols) > 0 {
			e.tbl[t.Name] = &t
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return e, nil
}

// Close closes the underlying store.
func (e *Engine) Close() error { return e.db.Close() }

// DB exposes the MVCC store (for tests and transactional demos).
func (e *Engine) DB() *mvcc.DB { return e.db }

func tablePrefix(table string) []byte { return []byte("t:" + table + ":") }

// increment returns the smallest byte string greater than every string with
// s as a prefix (Bigtable-style successor).
func incrementBytes(s []byte) []byte {
	out := append([]byte(nil), s...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return append(out, 0)
}

// rowKey encodes a row's storage key.
func rowKey(table string, pk Value) []byte {
	return []byte("t:" + table + ":" + pkString(pk))
}

func pkString(v Value) string {
	switch x := v.(type) {
	case int64:
		return fmt.Sprint(x)
	case string:
		return "s:" + x
	case bool:
		if x {
			return "b:1"
		}
		return "b:0"
	}
	return "n"
}

// Exec parses and runs one statement. SELECT returns column names and rows;
// other statements return (nil, nil, rowsAffected-as-single-row?) — instead
// non-SELECT statements return nil cols and the affected count via Result.
type Result struct {
	Cols     []string
	Rows     []Row
	Affected int64
}

// Exec runs one SQL statement.
func (e *Engine) Exec(query string) (*Result, error) {
	stmt, err := Parse(query)
	if err != nil {
		return nil, err
	}
	switch s := stmt.(type) {
	case *CreateStmt:
		return nil, e.execCreate(s)
	case *DropStmt:
		return nil, e.execDrop(s)
	case *InsertStmt:
		return nil, e.execInsert(s)
	case *UpdateStmt:
		n, err := e.execUpdate(s)
		if err != nil {
			return nil, err
		}
		return &Result{Affected: n}, nil
	case *DeleteStmt:
		n, err := e.execDelete(s)
		if err != nil {
			return nil, err
		}
		return &Result{Affected: n}, nil
	case *SelectStmt:
		return e.execSelect(s)
	}
	return nil, fmt.Errorf("sql: unknown statement type %T", stmt)
}

// Explain returns the physical plan tree for a query without running it.
func (e *Engine) Explain(query string) (string, error) {
	stmt, err := Parse(query)
	if err != nil {
		return "", err
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		return "", fmt.Errorf("sql: EXPLAIN supports SELECT only")
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	plan, _, _, err := e.planSelect(sel)
	if err != nil {
		return "", err
	}
	var sb strings.Builder
	writePlan(&sb, plan, 0)
	return sb.String(), nil
}

func writePlan(sb *strings.Builder, op operator, depth int) {
	sb.WriteString(strings.Repeat("  ", depth))
	sb.WriteString("-> ")
	sb.WriteString(op.describe())
	sb.WriteByte('\n')
	for _, c := range op.children() {
		writePlan(sb, c, depth+1)
	}
}

func (e *Engine) execCreate(s *CreateStmt) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.tbl[s.Table]; exists {
		return fmt.Errorf("sql: table %q already exists", s.Table)
	}
	pkCount := 0
	for _, c := range s.Cols {
		if c.PK {
			pkCount++
		}
	}
	if pkCount != 1 {
		return fmt.Errorf("sql: table %q must declare exactly one PRIMARY KEY", s.Table)
	}
	t := &Table{Name: s.Table, Cols: s.Cols}
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	if err := e.db.AutocommitPut([]byte("c:"+s.Table), raw); err != nil {
		return err
	}
	e.tbl[s.Table] = t
	return nil
}

func (e *Engine) execDrop(s *DropStmt) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.tbl[s.Table]; !exists {
		return fmt.Errorf("sql: table %q does not exist", s.Table)
	}
	prefix := tablePrefix(s.Table)
	var keys [][]byte
	err := e.db.ScanLatest(prefix, incrementBytes(prefix), func(k, _ []byte) bool {
		keys = append(keys, append([]byte(nil), k...))
		return true
	})
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := e.db.AutocommitDelete(k); err != nil {
			return err
		}
	}
	if err := e.db.AutocommitDelete([]byte("c:" + s.Table)); err != nil {
		return err
	}
	delete(e.tbl, s.Table)
	return nil
}

func (e *Engine) schema(table string) (*Table, error) {
	t, ok := e.tbl[table]
	if !ok {
		return nil, fmt.Errorf("sql: table %q does not exist", table)
	}
	return t, nil
}

func (e *Engine) execInsert(s *InsertStmt) error {
	e.mu.RLock()
	t, err := e.schema(s.Table)
	e.mu.RUnlock()
	if err != nil {
		return err
	}
	colIdx := map[string]int{}
	for i, c := range t.Cols {
		colIdx[c.Name] = i
	}
	var pkCol int
	for i, c := range t.Cols {
		if c.PK {
			pkCol = i
		}
	}
	for ri, src := range s.Rows {
		if len(src) != len(s.Columns) {
			return fmt.Errorf("sql: row %d has %d values for %d columns", ri, len(src), len(s.Columns))
		}
		row := make(Row, len(t.Cols))
		for vi, cname := range s.Columns {
			idx, ok := colIdx[cname]
			if !ok {
				return fmt.Errorf("sql: unknown column %q", cname)
			}
			v, err := evalConst(src[vi])
			if err != nil {
				return err
			}
			cv, err := coerce(v, t.Cols[idx].Type)
			if err != nil {
				return err
			}
			row[idx] = cv
		}
		if row[pkCol] == nil {
			return fmt.Errorf("sql: PRIMARY KEY %q must not be NULL", t.Cols[pkCol].Name)
		}
		raw, err := encodeRow(row)
		if err != nil {
			return err
		}
		if err := e.db.AutocommitPut(rowKey(t.Name, row[pkCol]), raw); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) execUpdate(s *UpdateStmt) (int64, error) {
	e.mu.RLock()
	t, err := e.schema(s.Table)
	e.mu.RUnlock()
	if err != nil {
		return 0, err
	}
	colIdx := map[string]int{}
	for i, c := range t.Cols {
		colIdx[c.Name] = i
	}
	var pkCol int
	for i, c := range t.Cols {
		if c.PK {
			pkCol = i
		}
	}
	env := singleEnv(t, t.Name)
	rows, err := e.scanTable(t, s.Where, env)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, tr := range rows {
		newRow := append(Row(nil), tr.row...)
		for _, set := range s.Set {
			idx, ok := colIdx[set.Col]
			if !ok {
				return n, fmt.Errorf("sql: unknown column %q", set.Col)
			}
			v, err := eval(set.E, env, tr.row)
			if err != nil {
				return n, err
			}
			cv, err := coerce(v, t.Cols[idx].Type)
			if err != nil {
				return n, err
			}
			newRow[idx] = cv
		}
		if newRow[pkCol] == nil {
			return n, fmt.Errorf("sql: PRIMARY KEY %q must not be NULL", t.Cols[pkCol].Name)
		}
		raw, err := encodeRow(newRow)
		if err != nil {
			return n, err
		}
		if err := e.db.AutocommitPut(rowKey(t.Name, newRow[pkCol]), raw); err != nil {
			return n, err
		}
		if pkString(newRow[pkCol]) != pkString(tr.row[pkCol]) {
			if err := e.db.AutocommitDelete(rowKey(t.Name, tr.row[pkCol])); err != nil {
				return n, err
			}
		}
		n++
	}
	return n, nil
}

func (e *Engine) execDelete(s *DeleteStmt) (int64, error) {
	e.mu.RLock()
	t, err := e.schema(s.Table)
	e.mu.RUnlock()
	if err != nil {
		return 0, err
	}
	env := singleEnv(t, t.Name)
	rows, err := e.scanTable(t, s.Where, env)
	if err != nil {
		return 0, err
	}
	pkCol := -1
	for i, c := range t.Cols {
		if c.PK {
			pkCol = i
			break
		}
	}
	var n int64
	for _, tr := range rows {
		if err := e.db.AutocommitDelete(rowKey(t.Name, tr.row[pkCol])); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// scanTable performs a filtered table scan (the only access path for now;
// secondary indexes are queued — see SQL.md).
func (e *Engine) scanTable(t *Table, where Expr, env *env) ([]tableRow, error) {
	prefix := tablePrefix(t.Name)
	var out []tableRow
	var scanErr error
	err := e.db.ScanLatest(prefix, incrementBytes(prefix), func(k, v []byte) bool {
		row, err := decodeRow(v, t)
		if err != nil {
			scanErr = err
			return false
		}
		if where != nil {
			match, err := evalBool(where, env, row)
			if err != nil {
				scanErr = err
				return false
			}
			if !match {
				return true
			}
		}
		out = append(out, tableRow{key: append([]byte(nil), k...), row: row})
		return true
	})
	if err != nil {
		return nil, err
	}
	if scanErr != nil {
		return nil, scanErr
	}
	return out, nil
}

type tableRow struct {
	key []byte
	row Row
}

func encodeRow(row Row) ([]byte, error) {
	arr := make([]json.RawMessage, len(row))
	for i, v := range row {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		arr[i] = b
	}
	raw, err := json.Marshal(arr)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func decodeRow(raw []byte, t *Table) (Row, error) {
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("sql: corrupt row in %q: %w", t.Name, err)
	}
	if len(arr) != len(t.Cols) {
		return nil, fmt.Errorf("sql: row width %d != schema width %d in %q", len(arr), len(t.Cols), t.Name)
	}
	row := make(Row, len(arr))
	for i, b := range arr {
		if string(b) == "null" {
			row[i] = nil
			continue
		}
		switch t.Cols[i].Type {
		case "INT":
			var n int64
			if err := json.Unmarshal(b, &n); err != nil {
				return nil, err
			}
			row[i] = n
		case "TEXT":
			var sv string
			if err := json.Unmarshal(b, &sv); err != nil {
				return nil, err
			}
			row[i] = sv
		case "BOOL":
			var bv bool
			if err := json.Unmarshal(b, &bv); err != nil {
				return nil, err
			}
			row[i] = bv
		}
	}
	return row, nil
}
