package sql

import (
	"strings"
	"testing"
)

// ---------- scalar / IN / EXISTS subqueries ----------

func TestScalarSubquery(t *testing.T) {
	e := idxTestEngine(t)

	res := mustExec(t, e, `SELECT name FROM emp WHERE salary = (SELECT MAX(salary) FROM emp)`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "ann" {
		t.Fatalf("scalar subquery equality: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE salary > (SELECT AVG(salary) FROM emp) ORDER BY name`)
	if len(res.Rows) != 3 || res.Rows[0][0] != "ann" || res.Rows[2][0] != "cat" {
		t.Fatalf("scalar subquery range: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT (SELECT COUNT(*) FROM emp) AS n, (SELECT MAX(budget) FROM dept) AS b FROM dept WHERE id = 1`)
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(5) || res.Rows[0][1] != int64(100) {
		t.Fatalf("scalar subqueries in projection: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT (SELECT budget FROM dept WHERE id = 99) FROM dept WHERE id = 1`)
	if len(res.Rows) != 1 || res.Rows[0][0] != nil {
		t.Fatalf("empty scalar subquery must yield NULL: %+v", res.Rows)
	}

	mustFail(t, e, `SELECT name FROM emp WHERE salary = (SELECT salary FROM emp)`,
		"more than 1 row")
	mustFail(t, e, `SELECT name FROM emp WHERE salary = (SELECT id, name FROM dept LIMIT 1)`,
		"1 column")
}

func TestInSubquery(t *testing.T) {
	e := idxTestEngine(t)

	res := mustExec(t, e, `SELECT name FROM emp WHERE dept IN (SELECT id FROM dept WHERE budget >= 50) ORDER BY name`)
	// budget>=50: eng(100), sales(50) -> ann, bob, cat
	if len(res.Rows) != 3 || res.Rows[0][0] != "ann" || res.Rows[2][0] != "cat" {
		t.Fatalf("IN subquery: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept NOT IN (SELECT id FROM dept WHERE budget >= 50) ORDER BY name`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "dan" {
		t.Fatalf("NOT IN subquery: %+v", res.Rows)
	}

	// NOT IN over a list containing NULL is never TRUE (three-valued logic).
	res = mustExec(t, e, `SELECT name FROM emp WHERE dept NOT IN (1, NULL)`)
	if len(res.Rows) != 0 {
		t.Fatalf("NOT IN with NULL must filter everything: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept IN (1, 2) ORDER BY name`)
	if len(res.Rows) != 3 || res.Rows[0][0] != "ann" || res.Rows[2][0] != "cat" {
		t.Fatalf("IN literal list: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept IN (2, NULL)`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("IN with NULL only drops on non-match: %+v", res.Rows)
	}
}

func TestExistsSubquery(t *testing.T) {
	e := idxTestEngine(t)

	res := mustExec(t, e, `SELECT name FROM emp WHERE EXISTS (SELECT id FROM dept WHERE budget > 24) ORDER BY name`)
	if len(res.Rows) != 5 {
		t.Fatalf("EXISTS true: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE EXISTS (SELECT id FROM dept WHERE budget > 1000)`)
	if len(res.Rows) != 0 {
		t.Fatalf("EXISTS false: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE NOT EXISTS (SELECT id FROM dept WHERE budget > 1000) ORDER BY name`)
	if len(res.Rows) != 5 {
		t.Fatalf("NOT EXISTS: %+v", res.Rows)
	}
}

// Correlated scalar subqueries (expression position) stay out of scope —
// the failure must be a clean error, never a wrong answer. Correlated
// EXISTS / IN in top-level AND positions ARE supported now (decorrelate.go).
func TestCorrelatedSubqueryRejected(t *testing.T) {
	e := idxTestEngine(t)
	mustFail(t, e, `SELECT name FROM emp WHERE salary > (SELECT AVG(salary) FROM emp e2 WHERE e2.dept = emp.dept)`,
		"top-level AND predicates")
	mustFail(t, e, `SELECT name FROM emp WHERE active = true OR EXISTS (SELECT id FROM dept WHERE budget = emp.salary)`,
		"top-level AND predicates")
}

// ---------- FULL OUTER JOIN ----------

func TestFullOuterJoin(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (4, 'legal', 5)`)

	res := mustExec(t, e, `SELECT emp.name, dept.name FROM emp FULL JOIN dept ON emp.dept = dept.id ORDER BY emp.name`)
	// matched: ann-eng, bob-eng, cat-sales, dan-hr; unmatched left: eve; unmatched right: legal
	if len(res.Rows) != 6 {
		t.Fatalf("full join row count: %+v", res.Rows)
	}
	var eve, legal bool
	for _, r := range res.Rows {
		if r[0] == "eve" && r[1] == nil {
			eve = true
		}
		if r[0] == nil && r[1] == "legal" {
			legal = true
		}
	}
	if !eve || !legal {
		t.Fatalf("full join must keep BOTH unmatched sides: %+v", res.Rows)
	}

	plan, err := e.Explain(`SELECT emp.name FROM emp FULL JOIN dept ON emp.dept = dept.id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "HashJoin[full]") {
		t.Fatalf("equi full join should use hash join with [full] tag:\n%s", plan)
	}

	plan, err = e.Explain(`SELECT emp.name FROM emp FULL JOIN dept ON emp.dept < dept.id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "NestedLoopJoin[full]") {
		t.Fatalf("non-equi full join should use nested loop with [full] tag:\n%s", plan)
	}
}

// ---------- mutation access paths ----------

func TestMutationUsesSecondaryIndex(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)

	before := e.mutationIndexScans.Load()
	res := mustExec(t, e, `UPDATE emp SET salary = salary + 1 WHERE dept = 2`)
	if e.mutationIndexScans.Load() != before+1 {
		t.Fatal("selective UPDATE should route through the secondary index")
	}
	if res.Affected != 1 {
		t.Fatalf("indexed update affected %d rows, want 1", res.Affected)
	}
	res = mustExec(t, e, `SELECT name FROM emp WHERE salary = 61`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("indexed update wrong rows: %+v", res.Rows)
	}

	before = e.mutationIndexScans.Load()
	if _, err := e.Exec(`DELETE FROM emp WHERE dept = 2`); err != nil {
		t.Fatal(err)
	}
	if e.mutationIndexScans.Load() != before+1 {
		t.Fatal("selective DELETE should route through the secondary index")
	}
	res = mustExec(t, e, `SELECT COUNT(*) FROM emp`)
	if res.Rows[0][0] != int64(4) {
		t.Fatalf("indexed delete wrong count: %+v", res.Rows)
	}

	// Non-selective predicate stays on the table scan path.
	before = e.mutationIndexScans.Load()
	if _, err := e.Exec(`UPDATE emp SET active = true WHERE salary > 0`); err != nil {
		t.Fatal(err)
	}
	if e.mutationIndexScans.Load() != before {
		t.Fatal("non-selective UPDATE must not use the index path")
	}
}

// ---------- ANALYZE ----------

func TestAnalyzeRefreshesNDV(t *testing.T) {
	e := idxTestEngine(t)
	e.tableStats(e.tbl["dept"]) // warm the cache at NDV 3
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (4, 'legal', 5)`)

	if ndv := e.tableStats(e.tbl["dept"]).NDV["name"]; ndv != 3 {
		t.Fatalf("incremental bump must keep NDV stale until refresh, got %d", ndv)
	}
	mustExec(t, e, `ANALYZE dept`)
	st := e.tableStats(e.tbl["dept"])
	if st.NDV["name"] != 4 || st.Rows != 4 {
		t.Fatalf("ANALYZE must recompute stats: rows=%d ndv=%d", st.Rows, st.NDV["name"])
	}
	mustFail(t, e, `ANALYZE missing`, "does not exist")
}
