package sql

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/vibe/distributed-sql-db/internal/lsm"
	"github.com/vibe/distributed-sql-db/internal/mvcc"
)

func newTestEngine(t *testing.T) (*Engine, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := mvcc.Open(lsm.Options{Dir: filepath.Join(dir, "data")})
	if err != nil {
		t.Fatalf("mvcc open: %v", err)
	}
	e, err := Open(db)
	if err != nil {
		t.Fatalf("sql open: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e, dir
}

func mustExec(t *testing.T, e *Engine, q string) *Result {
	t.Helper()
	res, err := e.Exec(q)
	if err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
	return res
}

func mustFail(t *testing.T, e *Engine, q string, wantSub string) {
	t.Helper()
	res, err := e.Exec(q)
	if err == nil {
		t.Fatalf("exec %q: expected error, got %+v", q, res)
	}
	if wantSub != "" && !strings.Contains(err.Error(), wantSub) {
		t.Fatalf("exec %q: error %q does not contain %q", q, err.Error(), wantSub)
	}
}

func seed(t *testing.T, e *Engine) {
	t.Helper()
	mustExec(t, e, `CREATE TABLE dept (id INT PRIMARY KEY, name TEXT, budget INT)`)
	mustExec(t, e, `CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept INT, salary INT, active BOOL)`)
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (1, 'eng', 100), (2, 'sales', 50), (3, 'hr', 25)`)
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES
		(10, 'ann', 1, 90, true),
		(11, 'bob', 1, 70, true),
		(12, 'cat', 2, 60, false),
		(13, 'dan', 3, 40, true),
		(14, 'eve', NULL, 30, false)`)
}

func rowOf(res *Result, i int) []Value { return res.Rows[i] }

func TestSelectWhereOrderLimit(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)

	res := mustExec(t, e, `SELECT name FROM emp WHERE dept = 1 ORDER BY salary DESC`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "ann" || res.Rows[1][0] != "bob" {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT id, name FROM emp WHERE active = true AND salary >= 40 ORDER BY id`)
	if len(res.Rows) != 3 {
		t.Fatalf("want 3 rows, got %+v", res.Rows)
	}
	if res.Cols[0] != "id" || res.Cols[1] != "name" {
		t.Fatalf("cols: %+v", res.Cols)
	}

	res = mustExec(t, e, `SELECT id FROM emp ORDER BY salary DESC LIMIT 2`)
	if len(res.Rows) != 2 || res.Rows[0][0] != int64(10) || res.Rows[1][0] != int64(11) {
		t.Fatalf("limit rows: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name, salary * 2 FROM emp WHERE id = 10`)
	if res.Rows[0][1] != int64(180) {
		t.Fatalf("expression: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept IS NULL`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "eve" {
		t.Fatalf("null filter: %+v", res.Rows)
	}
}

func TestInsertUpdateDelete(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)

	res := mustExec(t, e, `UPDATE emp SET salary = salary + 10 WHERE dept = 1`)
	if res.Affected != 2 {
		t.Fatalf("affected: %d", res.Affected)
	}
	res = mustExec(t, e, `SELECT salary FROM emp WHERE id = 10`)
	if res.Rows[0][0] != int64(100) {
		t.Fatalf("salary after update: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `DELETE FROM emp WHERE active = false`)
	if res.Affected != 2 {
		t.Fatalf("deleted: %d", res.Affected)
	}
	res = mustExec(t, e, `SELECT COUNT(*) FROM emp`)
	if res.Rows[0][0] != int64(3) {
		t.Fatalf("count after delete: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `UPDATE emp SET id = 90 WHERE id = 10`)
	if res.Affected != 1 {
		t.Fatalf("pk update affected: %d", res.Affected)
	}
	res = mustExec(t, e, `SELECT id, name FROM emp WHERE id = 90`)
	if len(res.Rows) != 1 || res.Rows[0][1] != "ann" {
		t.Fatalf("row after pk change: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT COUNT(*) FROM emp`)
	if res.Rows[0][0] != int64(3) {
		t.Fatalf("pk change duplicated rows: %+v", res.Rows[0])
	}

	mustFail(t, e, `UPDATE emp SET salary = 'x' WHERE id = 11`, "not an INT")
	mustFail(t, e, `SELECT nope FROM emp`, "unknown column")
}

func TestGroupByAggregates(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)

	res := mustExec(t, e, `SELECT dept, COUNT(*), SUM(salary), MIN(salary), MAX(salary), AVG(salary)
		FROM emp GROUP BY dept ORDER BY dept`)
	// NULL forms its own group per SQL semantics.
	want := [][]Value{
		{int64(1), int64(2), int64(160), int64(70), int64(90), int64(80)},
		{int64(2), int64(1), int64(60), int64(60), int64(60), int64(60)},
		{int64(3), int64(1), int64(40), int64(40), int64(40), int64(40)},
		{nil, int64(1), int64(30), int64(30), int64(30), int64(30)},
	}
	if len(res.Rows) != len(want) {
		t.Fatalf("groups: %+v", res.Rows)
	}
	for i, w := range want {
		for j, v := range w {
			if res.Rows[i][j] != v {
				t.Fatalf("row %d col %d: got %v want %v (%+v)", i, j, res.Rows[i][j], v, res.Rows[i])
			}
		}
	}

	res = mustExec(t, e, `SELECT COUNT(*) FROM emp`)
	if res.Rows[0][0] != int64(5) {
		t.Fatalf("global count: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `SELECT dept, COUNT(*) AS n FROM emp GROUP BY dept HAVING COUNT(*) > 1`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(1) {
		t.Fatalf("group+expr: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT SUM(salary) FROM emp WHERE dept = 1`)
	if res.Rows[0][0] != int64(160) {
		t.Fatalf("sum: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `SELECT dept, SUM(salary) FROM emp GROUP BY dept ORDER BY SUM(salary) DESC LIMIT 1`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(1) {
		t.Fatalf("order by agg: %+v", res.Rows)
	}

	mustFail(t, e, `SELECT name, COUNT(*) FROM emp GROUP BY dept`, "must appear in GROUP BY")
	mustFail(t, e, `SELECT * FROM emp GROUP BY dept`, "SELECT *")
}

func TestJoins(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)

	res := mustExec(t, e, `SELECT emp.name, dept.name FROM emp JOIN dept ON emp.dept = dept.id ORDER BY emp.id`)
	plan, err := e.Explain(`SELECT emp.name, dept.name FROM emp JOIN dept ON emp.dept = dept.id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "HashJoin") {
		t.Fatalf("equi join should use HashJoin, plan:\n%s", plan)
	}
	want := []string{"ann|eng", "bob|eng", "cat|sales", "dan|hr"}
	if len(res.Rows) != len(want) {
		t.Fatalf("join rows: %+v", res.Rows)
	}
	for i, w := range want {
		got := fmt.Sprintf("%v|%v", res.Rows[i][0], res.Rows[i][1])
		if got != w {
			t.Fatalf("row %d: got %q want %q", i, got, w)
		}
	}

	res = mustExec(t, e, `SELECT COUNT(*) FROM emp JOIN dept ON emp.dept = dept.id WHERE dept.budget > 40`)
	if res.Rows[0][0] != int64(3) {
		t.Fatalf("join+where: %+v", res.Rows[0])
	}

	res = mustExec(t, e, `SELECT emp.name FROM emp JOIN dept ON emp.salary < dept.budget ORDER BY emp.name`)
	plan, err = e.Explain(`SELECT emp.name FROM emp JOIN dept ON emp.salary < dept.budget`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "NestedLoopJoin") {
		t.Fatalf("non-equi join should use NestedLoopJoin, plan:\n%s", plan)
	}
	if len(res.Rows) != 7 {
		t.Fatalf("non-equi join rows: %+v", res.Rows)
	}

	mustFail(t, e, `SELECT name FROM emp JOIN dept ON emp.dept = dept.id`, "ambiguous")
	mustFail(t, e, `SELECT emp.name FROM emp JOIN dept ON emp.no = dept.id`, "both sides")
}

func TestExplainShape(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)

	plan, err := e.Explain(`SELECT name FROM emp WHERE dept = 1 ORDER BY salary DESC LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(plan), "\n")
	if !strings.HasPrefix(lines[0], "-> Limit") {
		t.Fatalf("root should be Limit:\n%s", plan)
	}
	joined := strings.Join(lines, "\n")
	for _, want := range []string{"Sort(salary DESC)", "Project(name)", "SeqScan(emp) [Filter((dept = 1))]"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("plan missing %q:\n%s", want, plan)
		}
	}

	plan, err = e.Explain(`SELECT dept, COUNT(*) FROM emp GROUP BY dept`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "HashAggregate(GROUP BY dept)") {
		t.Fatalf("grouped plan:\n%s", plan)
	}

	if _, err := e.Explain(`SELECT * FROM missing`); err == nil {
		t.Fatal("expected error for missing table")
	}
	if _, err := e.Explain(`INSERT INTO emp VALUES (1)`); err == nil {
		t.Fatal("expected error for non-SELECT")
	}
}

func TestCreateDropSchemaValidation(t *testing.T) {
	e, _ := newTestEngine(t)

	mustFail(t, e, `CREATE TABLE bad (a INT, b TEXT)`, "exactly one PRIMARY KEY")
	mustExec(t, e, `CREATE TABLE bad (a INT PRIMARY KEY, b TEXT)`)
	mustFail(t, e, `CREATE TABLE bad (a INT PRIMARY KEY)`, "already exists")
	mustExec(t, e, `INSERT INTO bad (a, b) VALUES (1, 'x')`)
	mustExec(t, e, `DROP TABLE bad`)
	mustFail(t, e, `SELECT COUNT(*) FROM bad`, "does not exist")
	mustFail(t, e, `DROP TABLE bad`, "does not exist")
}

func TestDurabilityReopen(t *testing.T) {
	e, dir := newTestEngine(t)
	seed(t, e)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := mvcc.Open(lsm.Options{Dir: filepath.Join(dir, "data")})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := Open(db)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()

	res := mustExec(t, e2, `SELECT COUNT(*) FROM emp`)
	if res.Rows[0][0] != int64(5) {
		t.Fatalf("rows after reopen: %+v", res.Rows[0])
	}
	res = mustExec(t, e2, `SELECT dept, SUM(salary) FROM emp GROUP BY dept ORDER BY dept`)
	if len(res.Rows) != 4 || res.Rows[0][1] != int64(160) {
		t.Fatalf("group after reopen: %+v", res.Rows)
	}
}

func lookupTable(e *Engine, name string) *Table {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.tbl[name]
}

func TestTransactionalSelectMVCC(t *testing.T) {
	e, _ := newTestEngine(t)
	seed(t, e)
	tbl := lookupTable(e, "emp")

	snap := e.DB().Begin(mvcc.Snapshot)

	mustExec(t, e, `UPDATE emp SET salary = 999 WHERE id = 10`)

	old, found, err := snap.Get([]byte("t:emp:10"))
	if err != nil || !found {
		t.Fatalf("snapshot get: %v %v", found, err)
	}
	snap.Rollback()
	oldRow, err := decodeRow(old, tbl)
	if err != nil {
		t.Fatal(err)
	}
	if oldRow[3] != int64(90) {
		t.Fatalf("snapshot should see pre-update value, got %+v", oldRow)
	}

	res := mustExec(t, e, `SELECT salary FROM emp WHERE id = 10`)
	if res.Rows[0][0] != int64(999) {
		t.Fatalf("latest read: %+v", res.Rows[0])
	}
}

func TestConcurrentEngineAccess(t *testing.T) {
	e, _ := newTestEngine(t)
	mustExec(t, e, `CREATE TABLE t (id INT PRIMARY KEY, n INT)`)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				q := fmt.Sprintf("INSERT INTO t (id, n) VALUES (%d, %d)", w*100+i, i)
				if _, err := e.Exec(q); err != nil {
					t.Errorf("insert: %v", err)
					return
				}
				if _, err := e.Exec(`SELECT COUNT(*) FROM t`); err != nil {
					t.Errorf("select: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	res := mustExec(t, e, `SELECT COUNT(*) FROM t`)
	if res.Rows[0][0] != int64(100) {
		t.Fatalf("count: %+v", res.Rows[0])
	}
}

func TestNullSemantics(t *testing.T) {
	e, _ := newTestEngine(t)
	mustExec(t, e, `CREATE TABLE n (id INT PRIMARY KEY, v INT)`)
	mustExec(t, e, `INSERT INTO n (id, v) VALUES (1, NULL), (2, 5)`)

	res := mustExec(t, e, `SELECT id FROM n WHERE v = NULL`)
	if len(res.Rows) != 0 {
		t.Fatalf("v = NULL must not match: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT COUNT(v) FROM n`)
	if res.Rows[0][0] != int64(1) {
		t.Fatalf("COUNT(col) skips NULL: %+v", res.Rows[0])
	}
	res = mustExec(t, e, `SELECT SUM(v) FROM n WHERE id > 0`)
	if res.Rows[0][0] != int64(5) {
		t.Fatalf("sum: %+v", res.Rows[0])
	}
	res = mustExec(t, e, `SELECT AVG(v) FROM n WHERE id > 100`)
	if res.Rows[0][0] != nil {
		t.Fatalf("AVG of empty: %+v", res.Rows[0])
	}
}
