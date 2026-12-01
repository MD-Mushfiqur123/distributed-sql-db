package sql

// Value is one SQL scalar: int64, string, bool, or nil (NULL).
type Value interface{}

// Expr is any scalar expression node.
type Expr interface{}

// Stmt is any parsed statement.
type Stmt interface{}

// CreateStmt defines a table.
type CreateStmt struct {
	Table string
	Cols  []ColDef
}

// ColDef is one column: type + optional PRIMARY KEY.
type ColDef struct {
	Name string
	Type string // INT | TEXT | BOOL
	PK   bool
}

// DropStmt removes a table and its rows.
type DropStmt struct{ Table string }

// CreateIndexStmt builds a (optionally UNIQUE) secondary index on one or
// more columns (composite indexes keep the leftmost-prefix rule).
type CreateIndexStmt struct {
	Name   string
	Table  string
	Cols   []string
	Unique bool
}

// DropIndexStmt removes a named index and its stored entries.
type DropIndexStmt struct {
	Name  string
	Table string
}

// InsertStmt inserts literal rows, or the output of a SELECT
// (INSERT INTO t (cols) SELECT ...; Select non-nil wins over Rows).
type InsertStmt struct {
	Table   string
	Columns []string
	Rows    [][]Expr
	Select  *SelectStmt
}

// UpdateStmt sets columns of matching rows.
type UpdateStmt struct {
	Table string
	Set   []SetClause
	Where Expr
}

// SetClause is one SET assignment.
type SetClause struct {
	Col string
	E   Expr
}

// DeleteStmt removes matching rows.
type DeleteStmt struct {
	Table string
	Where Expr
}

// SelectItem is one projection: *, expr, or expr AS alias.
type SelectItem struct {
	Star  bool
	E     Expr
	Alias string
}

// Join is a table join: Kind is "inner", "left", or "right" (OUTER is
// accepted after LEFT/RIGHT and ignored).
type Join struct {
	Table  string
	Alias  string
	Kind   string
	On     Expr
	OnCols [2]ColRef // populated when On is a single col=col equality
	Equi   bool
}

// SelectStmt is a (multi-table) query.
type SelectStmt struct {
	Items   []SelectItem
	From    string
	Alias   string
	Joins   []Join
	Where   Expr
	GroupBy []ColRef
	Having  Expr
	OrderBy []OrderItem
	Limit   *int64
}

// OrderItem is one ORDER BY term: a column or an aggregate call.
type OrderItem struct {
	E    Expr
	Desc bool
}

// ColRef references a column, optionally table-qualified.
type ColRef struct {
	Table string
	Col   string
}

// Lit is a literal value.
type Lit struct{ V Value }

// BinOp is a binary operator: = != < > <= >= AND OR + - * /.
type BinOp struct {
	Op   string
	L, R Expr
}

// UnaryOp is NOT or unary minus.
type UnaryOp struct {
	Op string
	E  Expr
}

// Func is an aggregate call: COUNT/SUM/MIN/MAX/AVG; Star=true is COUNT(*).
type Func struct {
	Name string
	Arg  Expr
	Star bool
}
