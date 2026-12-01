package sql

import (
	"strings"
	"testing"
)

// inListSeed builds a 100-row table with 10 well-populated groups so the
// ~25% selectivity rule (est*4 <= rows) admits the IN-list union plans.
func inListSeed(t *testing.T) *Engine {
	t.Helper()
	e, _ := newTestEngine(t)
	mustExec(t, e, `CREATE TABLE t (id INT PRIMARY KEY, g INT, v TEXT)`)
	var sb strings.Builder
	sb.WriteString(`INSERT INTO t (id, g, v) VALUES `)
	for i := 1; i <= 100; i++ {
		if i > 1 {
			sb.WriteString(", ")
		}
		sb.WriteString(`(`)
		sb.WriteString(itoa(i))
		sb.WriteString(`, `)
		sb.WriteString(itoa((i-1)/10 + 1))
		sb.WriteString(`, 'v`)
		sb.WriteString(itoa(i))
		sb.WriteString(`')`)
	}
	mustExec(t, e, sb.String())
	return e
}

func TestInListSecondaryIndexSeek(t *testing.T) {
	e := inListSeed(t)
	mustExec(t, e, `CREATE INDEX i_t_g ON t(g)`)

	plan, err := e.Explain(`SELECT v FROM t WHERE g IN (3, 7)`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexUnion(t, i_t_g) [2 seeks]") {
		t.Fatalf("expected IndexUnion plan, got:\n%s", plan)
	}

	res := mustExec(t, e, `SELECT id FROM t WHERE g IN (3, 7) ORDER BY id`)
	if len(res.Rows) != 20 {
		t.Fatalf("IN-list rows: %d", len(res.Rows))
	}
	for _, r := range res.Rows {
		id := r[0].(int64)
		if (id-1)/10+1 != 3 && (id-1)/10+1 != 7 {
			t.Fatalf("row outside IN groups: %v", r)
		}
	}

	res = mustExec(t, e, `SELECT id FROM t WHERE g IN (3, 3, 3) ORDER BY id`)
	if len(res.Rows) != 10 {
		t.Fatalf("duplicate list values: %d rows", len(res.Rows))
	}

	res = mustExec(t, e, `SELECT id FROM t WHERE g IN (3, 7) AND id > 25 ORDER BY id`)
	// g=3 covers ids 21..30 (5 rows survive id > 25), g=7 covers 61..70 (10).
	if len(res.Rows) != 15 || res.Rows[0][0] != int64(26) || res.Rows[14][0] != int64(70) {
		t.Fatalf("residual conjunct: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT id FROM t WHERE g IN (11, 12)`)
	if len(res.Rows) != 0 {
		t.Fatalf("empty seek: %+v", res.Rows)
	}
}

func TestInListTextIndexSeek(t *testing.T) {
	e := inListSeed(t)
	mustExec(t, e, `CREATE INDEX i_t_v ON t(v)`)

	plan, err := e.Explain(`SELECT id FROM t WHERE v IN ('v3', 'v50')`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexUnion(t, i_t_v) [2 seeks]") {
		t.Fatalf("expected IndexUnion plan, got:\n%s", plan)
	}
	res := mustExec(t, e, `SELECT id FROM t WHERE v IN ('v3', 'v50') ORDER BY id`)
	if len(res.Rows) != 2 || res.Rows[0][0] != int64(3) || res.Rows[1][0] != int64(50) {
		t.Fatalf("text seek rows: %+v", res.Rows)
	}
}

func TestInListPrimaryKeySeek(t *testing.T) {
	e := idxTestEngine(t)

	plan, err := e.Explain(`SELECT name FROM emp WHERE id IN (10, 12, 99)`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "PointUnion(emp, 3 keys)") {
		t.Fatalf("expected PointUnion plan, got:\n%s", plan)
	}
	res := mustExec(t, e, `SELECT name FROM emp WHERE id IN (10, 12, 99) ORDER BY name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "ann" || res.Rows[1][0] != "cat" {
		t.Fatalf("pk union rows: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE id IN (10, 12) AND active = false`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("pk union residual: %+v", res.Rows)
	}
}

func TestInListNullAndNotIn(t *testing.T) {
	e := idxTestEngine(t)
	mustExec(t, e, `CREATE INDEX i_emp_dept ON emp(dept)`)

	res := mustExec(t, e, `SELECT name FROM emp WHERE dept IN (2, NULL)`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("NULL list member: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept NOT IN (1, 3)`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "cat" {
		t.Fatalf("NOT IN: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT name FROM emp WHERE dept IN (1, 3) ORDER BY name`)
	if len(res.Rows) != 3 || res.Rows[2][0] != "dan" {
		t.Fatalf("IN over NULL rows: %+v", res.Rows)
	}

	plan, err := e.Explain(`SELECT name FROM emp WHERE dept NOT IN (1, 3)`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan, "IndexUnion") {
		t.Fatalf("NOT IN must not take the seek path:\n%s", plan)
	}
}

func TestInListNoIndexFallsBackToScan(t *testing.T) {
	e := idxTestEngine(t)
	plan, err := e.Explain(`SELECT name FROM emp WHERE dept IN (1, 3)`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "SeqScan(emp)") {
		t.Fatalf("unindexed IN should seq-scan:\n%s", plan)
	}
	res := mustExec(t, e, `SELECT name FROM emp WHERE dept IN (1, 3) ORDER BY name`)
	if len(res.Rows) != 3 {
		t.Fatalf("scan fallback rows: %+v", res.Rows)
	}
}

func TestInListMutationPaths(t *testing.T) {
	e := inListSeed(t)
	mustExec(t, e, `CREATE INDEX i_t_g ON t(g)`)

	before := e.mutationIndexScans.Load()
	mustExec(t, e, `UPDATE t SET v = 'x' WHERE g IN (3, 7)`)
	if got := e.mutationIndexScans.Load() - before; got != 1 {
		t.Fatalf("expected one index-union mutation scan, got %d", got)
	}
	res := mustExec(t, e, `SELECT COUNT(*) FROM t WHERE v = 'x'`)
	if res.Rows[0][0] != int64(20) {
		t.Fatalf("updated rows: %+v", res.Rows)
	}
	res = mustExec(t, e, `SELECT COUNT(*) FROM t WHERE g IN (3, 7) AND v != 'x'`)
	if res.Rows[0][0] != int64(0) {
		t.Fatalf("stragglers: %+v", res.Rows)
	}

	n, err := e.Exec(`DELETE FROM t WHERE id IN (1, 2, 999)`)
	if err != nil {
		t.Fatal(err)
	}
	if n.Affected != 2 {
		t.Fatalf("pk union delete count: %d", n.Affected)
	}
	res = mustExec(t, e, `SELECT COUNT(*) FROM t`)
	if res.Rows[0][0] != int64(98) {
		t.Fatalf("rows after delete: %+v", res.Rows)
	}
}

func TestInListCompositePrefix(t *testing.T) {
	e := inListSeed(t)
	mustExec(t, e, `CREATE INDEX i_t_g_id ON t(g, id)`)

	plan, err := e.Explain(`SELECT v FROM t WHERE g IN (2, 4) AND id > 45`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "IndexUnion(t, i_t_g_id)") {
		t.Fatalf("expected union on composite prefix:\n%s", plan)
	}
	res := mustExec(t, e, `SELECT id FROM t WHERE g IN (2, 4) AND id > 45 ORDER BY id`)
	// g=2 → ids 11..20, g=4 → 31..40; id > 45 excludes both groups.
	if len(res.Rows) != 0 {
		t.Fatalf("composite residual: %+v", res.Rows)
	}
}
