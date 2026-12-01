package sql

import (
	"strings"
	"testing"
)

// ---------- LEFT / RIGHT JOIN ----------

func TestLeftJoinKeepsUnmatchedLeftRows(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (4, 'legal', 5)`)

	res := mustExec(t, e, `SELECT dept.name, emp.name FROM dept LEFT JOIN emp ON dept.id = emp.dept`)
	if len(res.Rows) != 5 { // 3 matched depts (eng has 2) + 1 unmatched legal
		t.Fatalf("left join row count: %+v", res.Rows)
	}
	var legal []Row
	for _, r := range res.Rows {
		if r[0] == "legal" {
			legal = append(legal, r)
		}
	}
	if len(legal) != 1 || legal[0][1] != nil {
		t.Fatalf("unmatched left row must keep NULL right side: %+v", legal)
	}

	// INNER join drops the unmatched dept.
	res = mustExec(t, e, `SELECT dept.name FROM dept JOIN emp ON dept.id = emp.dept WHERE dept.name = 'legal'`)
	if len(res.Rows) != 0 {
		t.Fatalf("inner join must drop unmatched left rows: %+v", res.Rows)
	}
}

func TestRightJoinKeepsUnmatchedRightRows(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (4, 'legal', 5)`)

	res := mustExec(t, e, `SELECT emp.name, dept.name FROM emp RIGHT JOIN dept ON emp.dept = dept.id`)
	if len(res.Rows) != 5 {
		t.Fatalf("right join row count: %+v", res.Rows)
	}
	var legal []Row
	for _, r := range res.Rows {
		if r[1] == "legal" {
			legal = append(legal, r)
		}
	}
	if len(legal) != 1 || legal[0][0] != nil {
		t.Fatalf("unmatched right row must keep NULL left side: %+v", legal)
	}
}

func TestOuterJoinNonEquiUsesNestedLoop(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `INSERT INTO dept (id, name, budget) VALUES (4, 'legal', 5)`)
	res := mustExec(t, e, `SELECT emp.name, dept.name FROM emp LEFT JOIN dept ON emp.dept < dept.id WHERE emp.id = 10`)
	// emp 10 (dept 1) matches depts 2,3,4 (ids > 1)
	if len(res.Rows) != 3 {
		t.Fatalf("non-equi left join rows: %+v", res.Rows)
	}
}

func TestExplainShowsJoinKind(t *testing.T) {
	e := idxTestEngine(t)
	plan, err := e.Explain(`SELECT emp.name FROM emp LEFT JOIN dept ON emp.dept = dept.id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "HashJoin[left]") {
		t.Fatalf("equi LEFT join should plan HashJoin[left]:\n%s", plan)
	}
	plan, err = e.Explain(`SELECT emp.name FROM emp RIGHT JOIN dept ON emp.dept < dept.id`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "NestedLoopJoin[right]") {
		t.Fatalf("non-equi RIGHT join should plan NestedLoopJoin[right]:\n%s", plan)
	}
}

// ---------- INSERT ... SELECT ----------

func TestInsertSelect(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE TABLE emp2 (id INT PRIMARY KEY, name TEXT, dept INT, salary INT, active BOOL)`)
	mustExec(t, e, `INSERT INTO emp2 (id, name, dept, salary, active) SELECT id + 100, name, dept, salary, active FROM emp WHERE dept = 1`)

	res := mustExec(t, e, `SELECT name, dept FROM emp2`)
	if len(res.Rows) != 2 {
		t.Fatalf("insert-select rows: %+v", res.Rows)
	}
	seen := map[Value]bool{}
	for _, r := range res.Rows {
		seen[r[0]] = true
	}
	if !seen["ann"] || !seen["bob"] {
		t.Fatalf("insert-select lost rows: %+v", res.Rows)
	}

	// Duplicate PK from the selected rows must fail.
	mustFail(t, e, `INSERT INTO emp2 (id, name, dept, salary, active) SELECT id + 100, name, dept, salary, active FROM emp WHERE dept = 1`,
		"duplicate PRIMARY KEY")

	// Column count mismatch must fail.
	mustFail(t, e, `INSERT INTO emp2 (id, name) SELECT id, name, dept FROM emp`, "produces 3 columns for 2 targets")
}

// ---------- composite indexes ----------

func TestCompositeIndexEquality(t *testing.T) {
	e := idxTestEngine(t)
	for i := 100; i < 140; i++ {
		mustExec(t, e, "INSERT INTO emp (id, name, dept, salary, active) VALUES ("+
			itoa(i)+", 'w"+itoa(i)+"', "+itoa(i%5)+", "+itoa(i*10)+", true)")
	}
	mustExec(t, e, `CREATE INDEX i_emp_dept_sal ON emp(dept, salary)`)

	plan, err := e.Explain(`SELECT name FROM emp WHERE dept = 2 AND salary = 1200`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexScan(emp, i_emp_dept_sal)") {
		t.Fatalf("both-column equality should use the composite index:\n%s", plan)
	}

	res := mustExec(t, e, `SELECT name FROM emp WHERE dept = 2 AND salary = 1120`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "w112" {
		t.Fatalf("composite equality result: %+v", res.Rows)
	}

	// Second column alone cannot use the composite index.
	plan, err = e.Explain(`SELECT name FROM emp WHERE salary = 1120`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan, "IndexScan") {
		t.Fatalf("leftmost-prefix violated:\n%s", plan)
	}

	// Prefix-only equality on the first column still uses the index, with a
	// residual on the second.
	plan, err = e.Explain(`SELECT name FROM emp WHERE dept = 2 AND salary > 1150`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexScan") || !strings.Contains(plan, "Filter") {
		t.Fatalf("range-on-second-column plan:\n%s", plan)
	}
	res = mustExec(t, e, `SELECT name FROM emp WHERE dept = 2 AND salary > 1150`)
	if len(res.Rows) == 0 {
		t.Fatal("range on 2nd column returned nothing")
	}
	for _, r := range res.Rows {
		row := mustExec(t, e, "SELECT salary FROM emp WHERE name = '"+r[0].(string)+"'").Rows[0]
		if row[0].(int64) <= 1150 {
			t.Fatalf("residual filter leak: %+v", r)
		}
	}
}

func TestCompositeIndexOrderingAndEquivalence(t *testing.T) {
	e := idxTestEngine(t)
	for i := 0; i < 60; i++ {
		mustExec(t, e, "INSERT INTO emp (id, name, dept, salary, active) VALUES ("+
			itoa(i+200)+", 'x"+itoa(i)+"', "+itoa(i%3)+", "+itoa((i*7)%97)+", true)")
	}
	mustExec(t, e, `CREATE INDEX i_emp_d_s ON emp(dept, salary)`)

	// IndexScan and SeqScan must agree on every range combination.
	for _, q := range []string{
		`SELECT id FROM emp WHERE dept = 1`,
		`SELECT id FROM emp WHERE dept = 1 AND salary = 35`,
		`SELECT id FROM emp WHERE dept = 1 AND salary < 20`,
		`SELECT id FROM emp WHERE dept = 2 AND salary >= 40`,
		`SELECT id FROM emp WHERE dept >= 1 AND dept < 3 AND salary > 10`,
		`SELECT id FROM emp WHERE dept = 0 AND salary <= 30 AND active = true`,
	} {
		idx := mustExec(t, e, q).Rows
		// force seq scan by dropping the index
		mustExec(t, e, `DROP INDEX i_emp_d_s ON emp`)
		seq := mustExec(t, e, q).Rows
		mustExec(t, e, `CREATE INDEX i_emp_d_s ON emp(dept, salary)`)
		if len(idx) != len(seq) {
			t.Fatalf("%s: index %d rows vs seq %d rows", q, len(idx), len(seq))
		}
		sumIdx, sumSeq := 0, 0
		for i := range idx {
			sumIdx += int(idx[i][0].(int64))
			sumSeq += int(seq[i][0].(int64))
		}
		if sumIdx != sumSeq {
			t.Fatalf("%s: row sets differ (index %d vs seq %d)", q, sumIdx, sumSeq)
		}
	}
}

func TestCompositeUniqueViolation(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE UNIQUE INDEX i_emp_d_n ON emp(dept, name)`)

	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (30, 'zed', 9, 10, true)`)
	mustFail(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (31, 'zed', 9, 11, true)`,
		"violates UNIQUE index")
	// Same name in another dept is fine (tuple differs).
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (32, 'zed', 10, 11, true)`)
	// NULL in any tuple column never collides.
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (33, 'zed', NULL, 11, true)`)
	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (34, 'zed', NULL, 12, true)`)
}

// ---------- incremental stats ----------

func TestIncrementalStatsRowCount(t *testing.T) {
	e := idxTestEngine(t)

	s1 := e.tableStats(e.tbl["emp"])
	if s1.Rows != 5 {
		t.Fatalf("seed rows: %d", s1.Rows)
	}

	mustExec(t, e, `INSERT INTO emp (id, name, dept, salary, active) VALUES (50, 'new1', 1, 1, true), (51, 'new2', 1, 2, true)`)
	s2 := e.tableStats(e.tbl["emp"])
	if s2 != s1 {
		t.Fatal("insert should bump the cached stats in place, not recompute")
	}
	if s2.Rows != 7 {
		t.Fatalf("rows after insert: %d", s2.Rows)
	}

	n, err := e.Exec(`DELETE FROM emp WHERE id >= 50`)
	if err != nil {
		t.Fatal(err)
	}
	if n.Affected != 2 {
		t.Fatalf("deleted %d", n.Affected)
	}
	if e.tableStats(e.tbl["emp"]).Rows != 5 {
		t.Fatalf("rows after delete: %d", e.tableStats(e.tbl["emp"]).Rows)
	}
}
