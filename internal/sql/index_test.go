package sql

import (
	"strings"
	"testing"
)

func idxTestEngine(t *testing.T) *Engine {
	t.Helper()
	e, _ := newTestEngine(t)
	seed(t, e)
	return e
}

func TestCreateDropIndex(t *testing.T) {
	e := idxTestEngine(t)

	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)
	mustExec(t, e, `CREATE UNIQUE INDEX i_emp_name ON emp(name)`)

	res := mustExec(t, e, `SELECT name FROM emp WHERE dept = 2`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("index scan rows: %+v", res.Rows)
	}

	mustFail(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`, "already exists")
	mustFail(t, e, `CREATE INDEX i_bad ON emp(nope)`, "unknown column")
	mustFail(t, e, `CREATE INDEX i_x ON missing(id)`, "does not exist")

	mustExec(t, e, `DROP INDEX i_emp_dept ON emp`)
	mustFail(t, e, `DROP INDEX i_emp_dept ON emp`, "does not exist")

	mustExec(t, e, `DROP TABLE emp`)
	mustExec(t, e, `CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept INT, salary INT, active BOOL)`)
	res = mustExec(t, e, `SELECT name FROM emp WHERE dept = 2`)
	if len(res.Rows) != 0 {
		t.Fatalf("dropped table rows leaked: %+v", res.Rows)
	}
}

func TestUniqueIndexViolation(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE UNIQUE INDEX i_emp_name ON emp(name)`)

	mustFail(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (20, 'ann', 1, 10, true)`,
		"violates UNIQUE index")
	mustFail(t, e, `UPDATE emp SET name = 'bob' WHERE id = 10`, "violates UNIQUE index")

	mustExec(t, e, `UPDATE emp SET name = 'anna' WHERE id = 10`)
	res := mustExec(t, e, `SELECT name FROM emp WHERE name = 'anna'`)
	if len(res.Rows) != 1 {
		t.Fatalf("unique rename lost: %+v", res.Rows)
	}

	mustExec(t, e, `DELETE FROM emp WHERE name = 'ann'`)
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (21, 'ann', 1, 55, false)`)

	mustExec(t, e, `DROP TABLE emp`)
	mustExec(t, e, `CREATE TABLE emp2 (id INT PRIMARY KEY, name TEXT)`)
	mustExec(t, e, `INSERT INTO emp2 (id, name) VALUES (1, 'dup'), (2, 'dup')`)
	mustFail(t, e, `CREATE UNIQUE INDEX i_emp2_name ON emp2(name)`, "violates UNIQUE index")
}

func TestIndexMaintenanceAfterUpdateAndDelete(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)

	mustExec(t, e, `UPDATE emp SET dept = 3 WHERE id = 10`)
	res := mustExec(t, e, `SELECT id FROM emp WHERE dept = 3 ORDER BY id`)
	if len(res.Rows) != 2 {
		t.Fatalf("after update, dept=3 rows: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept = 1 ORDER BY id`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(11) {
		t.Fatalf("stale index entry after update: %+v", res.Rows)
	}

	mustExec(t, e, `DELETE FROM emp WHERE id = 11`)
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept = 1`)
	if len(res.Rows) != 0 {
		t.Fatalf("stale index entry after delete: %+v", res.Rows)
	}

	mustExec(t, e, `CREATE INDEX i_emp_id ON emp(id)`)
	mustExec(t, e, `UPDATE emp SET id = 99 WHERE id = 12`)
	res = mustExec(t, e, `SELECT name FROM emp WHERE id = 99`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("PK move not visible through index: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT name FROM emp WHERE id = 12`)
	if len(res.Rows) != 0 {
		t.Fatalf("old PK still in index: %+v", res.Rows)
	}
}

func TestIndexRangeScanIntegerOrdering(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES
		(15, 'fin', 1, 9, true),
		(16, 'gus', 1, 10, true),
		(17, 'hal', 1, 100, false),
		(18, 'ivy', 1, 999, true)`)

	mustExec(t, e, `CREATE INDEX i_emp_salary ON emp(salary)`)

	res := mustExec(t, e, `SELECT salary FROM emp WHERE salary > 9 AND salary <= 100 ORDER BY salary`)
	if len(res.Rows) != 7 || res.Rows[0][0] != int64(10) || res.Rows[1][0] != int64(30) || res.Rows[6][0] != int64(100) {
		t.Fatalf("int range scan wrong (9 vs 10 encoding): %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT salary FROM emp WHERE salary >= 10 AND salary < 999 ORDER BY salary`)
	if len(res.Rows) != 7 || res.Rows[0][0] != int64(10) || res.Rows[1][0] != int64(30) {
		t.Fatalf("int half-open range wrong: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT salary FROM emp WHERE salary < 10 ORDER BY salary`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(9) {
		t.Fatalf("negative-side range wrong: %+v", res.Rows)
	}

	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (19, 'joe', 1, -5, true)`)
	res = mustExec(t, e, `SELECT salary FROM emp WHERE salary < 0`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(-5) {
		t.Fatalf("negative int range wrong: %+v", res.Rows)
	}
}

func TestIndexTextAndBoolScans(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE INDEX i_emp_name ON emp(name)`)

	res := mustExec(t, e, `SELECT id FROM emp WHERE name = 'eve'`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(14) {
		t.Fatalf("text eq scan: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE name >= 'b' AND name <= 'd' ORDER BY name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "bob" || res.Rows[1][0] != "cat" {
		t.Fatalf("text range scan: %+v", res.Rows)
	}

	mustExec(t, e, `CREATE INDEX i_emp_active ON emp(active)`)
	res = mustExec(t, e, `SELECT id FROM emp WHERE active = false ORDER BY id`)
	if len(res.Rows) != 2 {
		t.Fatalf("bool eq scan: %+v", res.Rows)
	}
}

func TestIndexSkipsNulls(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)

	res := mustExec(t, e, `SELECT id FROM emp WHERE dept = 1 ORDER BY id`)
	if len(res.Rows) != 2 {
		t.Fatalf("dept=1 rows: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept IS NULL`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(14) {
		t.Fatalf("IS NULL should still find NULL rows via scan: %+v", res.Rows)
	}
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (30, 'kit', NULL, 1, true)`)
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept > -1000000 ORDER BY id`)
	for _, r := range res.Rows {
		if r[0] == int64(30) {
			t.Fatalf("NULL-indexed row leaked through range: %+v", res.Rows)
		}
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE id = 30`)
	if len(res.Rows) != 1 {
		t.Fatalf("NULL-dept row not readable via PK: %+v", res.Rows)
	}
}

func TestPlannerPicksIndexScan(t *testing.T) {
	e := idxTestEngine(t)
	for i := 100; i < 130; i++ {
		mustExec(t, e, "INSERT INTO emp (id, name, dept, salary, active) VALUES ("+
			itoa(i)+", 'w"+itoa(i)+"', "+itoa(i%5)+", "+itoa(i*10)+", true)")
	}
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)

	plan, err := e.Explain(`SELECT name FROM emp WHERE dept = 3`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexScan(emp, i_emp_dept)") {
		t.Fatalf("planner should pick IndexScan for selective equality:\n%s", plan)
	}

	plan, err = e.Explain(`SELECT name FROM emp WHERE dept = 3 AND salary > 500`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexScan") || !strings.Contains(plan, "Filter") {
		t.Fatalf("residual predicate missing from IndexScan plan:\n%s", plan)
	}

	plan, err = e.Explain(`SELECT name FROM emp WHERE salary > 0`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "SeqScan(emp)") {
		t.Fatalf("unindexed predicate should stay SeqScan:\n%s", plan)
	}
	if strings.Contains(plan, "IndexScan") {
		t.Fatalf("planner should not use dept index for salary predicate:\n%s", plan)
	}

	mustExec(t, e, `DROP INDEX i_emp_dept ON emp`)
	plan, err = e.Explain(`SELECT name FROM emp WHERE dept = 3`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan, "IndexScan") {
		t.Fatalf("dropped index still used:\n%s", plan)
	}
}

func TestIndexScanResultsMatchSeqScan(t *testing.T) {
	e := idxTestEngine(t)
	for i := 40; i < 60; i++ {
		mustExec(t, e, "INSERT INTO emp (id, name, dept, salary, active) VALUES ("+
			itoa(i)+", 'x"+itoa(i)+"', "+itoa(i%3)+", "+itoa(i)+", "+boolLit(i%2 == 0)+")")
	}
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)
	mustExec(t, e, `CREATE INDEX i_emp_active ON emp(active)`)

	for _, q := range []string{
		`SELECT id, name FROM emp WHERE dept = 1 ORDER BY id`,
		`SELECT id FROM emp WHERE dept < 2 AND active = true ORDER BY id`,
		`SELECT id FROM emp WHERE dept != 1 ORDER BY id`,
		`SELECT COUNT(*) FROM emp WHERE dept = 2`,
		`SELECT dept, COUNT(*) FROM emp WHERE dept >= 1 GROUP BY dept ORDER BY dept`,
	} {
		viaIndex := mustExec(t, e, q)
		mustExec(t, e, `DROP INDEX i_emp_dept ON emp`)
		viaSeq := mustExec(t, e, q)
		mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)
		if len(viaIndex.Rows) != len(viaSeq.Rows) {
			t.Fatalf("%q: index path %d rows vs seq path %d rows", q, len(viaIndex.Rows), len(viaSeq.Rows))
		}
		for i := range viaIndex.Rows {
			for j := range viaIndex.Rows[i] {
				if viaIndex.Rows[i][j] != viaSeq.Rows[i][j] {
					t.Fatalf("%q: row %d mismatch: %v vs %v", q, i, viaIndex.Rows[i], viaSeq.Rows[i])
				}
			}
		}
	}
}

func TestTableStatsAndInvalidation(t *testing.T) {
	e := idxTestEngine(t)
	st := e.tableStats(e.tbl["emp"])
	if st.Rows != 5 {
		t.Fatalf("stats rows = %d, want 5", st.Rows)
	}
	if st.NDV["dept"] != 3 {
		t.Fatalf("dept NDV = %d, want 3", st.NDV["dept"])
	}
	if st.NDV["name"] != 5 {
		t.Fatalf("name NDV = %d, want 5", st.NDV["name"])
	}

	cached := e.stats.get("emp")
	if cached == nil || cached != st {
		t.Fatalf("stats not cached")
	}

	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (50, 'zed', 4, 1, true)`)
	if e.stats.get("emp") != cached {
		t.Fatalf("insert should bump cached stats in place, not invalidate")
	}
	st = e.tableStats(e.tbl["emp"])
	if st.Rows != 6 {
		t.Fatalf("incrementally bumped stats wrong: rows=%d", st.Rows)
	}
	if st.NDV["dept"] != 3 {
		t.Fatalf("bump must keep NDV approximate (stale until refresh): deptNDV=%d", st.NDV["dept"])
	}

	mustExec(t, e, `DELETE FROM emp WHERE id = 50`)
	st = e.tableStats(e.tbl["emp"])
	if st.Rows != 5 {
		t.Fatalf("stats after delete: %d", st.Rows)
	}

	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)
	mustExec(t, e, `DROP TABLE emp`)
	if e.stats.get("emp") != nil {
		t.Fatalf("stats not dropped with table")
	}
}

func TestEstimateRowsUsesStats(t *testing.T) {
	e := idxTestEngine(t)
	for i := 100; i < 130; i++ {
		mustExec(t, e, "INSERT INTO emp (id, name, dept, salary, active) VALUES ("+
			itoa(i)+", 'w"+itoa(i)+"', "+itoa(i%5)+", "+itoa(i*10)+", true)")
	}
	emp := e.tbl["emp"]
	if got := e.estimateRows(emp, mustParseWhere(t, e, `dept = 3`)); got != 7 {
		t.Fatalf("eq estimate = %d, want 7 (35 rows / NDV 5)", got)
	}
	if got := e.estimateRows(emp, mustParseWhere(t, e, `dept != 3`)); got != 28 {
		t.Fatalf("neq estimate = %d, want 28", got)
	}
	if got := e.estimateRows(emp, mustParseWhere(t, e, `salary > 0`)); got != 11 {
		t.Fatalf("range estimate = %d, want 11 (1/3 of 35)", got)
	}
	if got := e.estimateRows(emp, mustParseWhere(t, e, `dept = 3 AND salary > 0`)); got != 2 {
		t.Fatalf("AND estimate = %d, want 2", got)
	}
}

func mustParseWhere(t *testing.T, e *Engine, cond string) Expr {
	t.Helper()
	res, err := e.Exec("SELECT id FROM emp WHERE " + cond)
	if err != nil {
		t.Fatal(err)
	}
	_ = res
	stmt, err := Parse("SELECT id FROM emp WHERE " + cond)
	if err != nil {
		t.Fatal(err)
	}
	return stmt.(*SelectStmt).Where
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func boolLit(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func TestPointGetPlanAndSemantics(t *testing.T) {
	e := idxTestEngine(t)

	plan, err := e.Explain(`SELECT name FROM emp WHERE id = 12`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "PointGet(emp, 12)") {
		t.Fatalf("pk equality should plan PointGet:\n%s", plan)
	}

	plan, err = e.Explain(`SELECT name FROM emp WHERE 12 = id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "PointGet(emp, 12)") {
		t.Fatalf("flipped pk equality should plan PointGet:\n%s", plan)
	}

	plan, err = e.Explain(`SELECT name FROM emp WHERE id = 12 AND salary > 0`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan, "PointGet") {
		t.Fatalf("AND-chain is not a bare pk lookup:\n%s", plan)
	}

	res := mustExec(t, e, `SELECT name FROM emp WHERE id = 12`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("PointGet rows: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT name FROM emp WHERE id = 999`)
	if len(res.Rows) != 0 {
		t.Fatalf("PointGet miss: %+v", res.Rows)
	}

	mustExec(t, e, `UPDATE emp SET name = 'carl' WHERE id = 12`)
	res = mustExec(t, e, `SELECT name FROM emp WHERE id = 12`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "carl" {
		t.Fatalf("pk update not visible via PointGet: %+v", res.Rows)
	}
	mustExec(t, e, `DELETE FROM emp WHERE id = 12`)
	res = mustExec(t, e, `SELECT name FROM emp WHERE id = 12`)
	if len(res.Rows) != 0 {
		t.Fatalf("deleted row still visible via PointGet: %+v", res.Rows)
	}

	mustFail(t, e, `SELECT name FROM emp WHERE id = 'notanint'`, "compare")
}

func TestThreeValuedLogicANDORWithNull(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (60, 'nul', NULL, 1, NULL)`)

	res := mustExec(t, e, `SELECT id FROM emp WHERE dept = NULL AND id = 60`)
	if len(res.Rows) != 0 {
		t.Fatalf("NULL AND false must be false (row filtered): %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept = 1 OR id = 60 ORDER BY id`)
	if len(res.Rows) < 1 {
		t.Fatalf("OR with UNKNOWN: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE dept IS NULL AND active IS NULL`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(60) {
		t.Fatalf("IS NULL AND IS NULL: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT id FROM emp WHERE NOT dept = NULL`)
	if len(res.Rows) != 0 {
		t.Fatalf("NOT UNKNOWN must stay UNKNOWN: %+v", res.Rows)
	}
	mustFail(t, e, `SELECT id FROM emp WHERE dept = 1 AND 5`, "BOOL")
}
