package sql

import (
	"strings"
	"testing"
)

// decorTestEngine seeds a customer/order pair with an orphan reference and
// NULL-bearing values for the semi/anti-join unnesting tests.
func decorTestEngine(t *testing.T) *Engine {
	t.Helper()
	e, _ := newTestEngine(t)
	mustExec(t, e, `CREATE TABLE cust (id INT PRIMARY KEY, name TEXT, region TEXT)`)
	mustExec(t, e, `CREATE TABLE ord (id INT PRIMARY KEY, cust INT, amt INT, region TEXT)`)
	mustExec(t, e, `INSERT INTO cust (id, name, region) VALUES
		(1, 'a', 'east'), (2, 'b', 'west'), (3, 'c', 'east'), (4, 'd', 'north')`)
	mustExec(t, e, `INSERT INTO ord (id, cust, amt, region) VALUES
		(1, 1, 100, 'east'), (2, 1, 70, 'east'), (3, 2, 200, 'west'), (4, 2, 20, 'east'),
		(5, 9, 999, 'east'), (6, NULL, 500, 'west')`)
	return e
}

func TestCorrelatedExistsSemiJoin(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.amt > 30) ORDER BY c.name`)
	// a: two matching orders (emitted once); b: order 3; c/d: none.
	if len(res.Rows) != 2 || res.Rows[0][0] != "a" || res.Rows[1][0] != "b" {
		t.Fatalf("EXISTS semi: %+v", res.Rows)
	}

	plan, err := e.Explain(`SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id)`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "SemiJoin(c.id = ord.cust)") {
		t.Fatalf("expected SemiJoin plan, got:\n%s", plan)
	}
}

func TestCorrelatedNotExistsAntiJoin(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE NOT EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id) ORDER BY c.name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "c" || res.Rows[1][0] != "d" {
		t.Fatalf("NOT EXISTS anti: %+v", res.Rows)
	}

	plan, err := e.Explain(`SELECT c.name FROM cust c WHERE NOT EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id)`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "AntiJoin(c.id = ord.cust)") {
		t.Fatalf("expected AntiJoin plan, got:\n%s", plan)
	}
}

func TestCorrelatedInSemiJoin(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id IN (SELECT o.cust FROM ord o WHERE o.amt > 30) ORDER BY c.name`)
	// ord.cust values with amt > 30: 1, 1, 2 (500), 9 (orphan) → a, b, each once.
	if len(res.Rows) != 2 || res.Rows[0][0] != "a" || res.Rows[1][0] != "b" {
		t.Fatalf("IN semi: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id NOT IN (SELECT o.cust FROM ord o WHERE o.amt > 30 AND o.cust IS NOT NULL) ORDER BY c.name`)
	// The IS NOT NULL filter keeps ord 6's NULL cust out of the list → c, d remain.
	if len(res.Rows) != 2 || res.Rows[0][0] != "c" || res.Rows[1][0] != "d" {
		t.Fatalf("NOT IN anti: %+v", res.Rows)
	}
}

func TestCorrelatedNotInNullSemantics(t *testing.T) {
	e := decorTestEngine(t)

	mustExec(t, e, `INSERT INTO ord (id, cust, amt, region) VALUES (7, NULL, 10, 'east')`)
	// NOT IN over a list containing NULL is UNKNOWN for every row → empty.
	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id NOT IN (SELECT o.cust FROM ord o)`)
	if len(res.Rows) != 0 {
		t.Fatalf("NOT IN with NULL must be empty: %+v", res.Rows)
	}
	// Plain IN is unaffected by NULL list members.
	res = mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id IN (SELECT o.cust FROM ord o) ORDER BY c.name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "a" || res.Rows[1][0] != "b" {
		t.Fatalf("IN with NULL: %+v", res.Rows)
	}
	// NOT EXISTS is two-valued: NULL build keys simply never match.
	res = mustExec(t, e, `SELECT c.name FROM cust c WHERE NOT EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id) ORDER BY c.name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "c" || res.Rows[1][0] != "d" {
		t.Fatalf("NOT EXISTS with NULL build keys: %+v", res.Rows)
	}
}

func TestCorrelatedMultiKey(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.region = c.region) ORDER BY c.name`)
	// (1,'east') matches ords 1,2; (2,'west') matches ord 3; ord 4 is (2,'east') — no; c has no orders.
	if len(res.Rows) != 2 || res.Rows[0][0] != "a" || res.Rows[1][0] != "b" {
		t.Fatalf("multi-key semi: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT c.name FROM cust c WHERE NOT EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.region = c.region) ORDER BY c.name`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "c" || res.Rows[1][0] != "d" {
		t.Fatalf("multi-key anti: %+v", res.Rows)
	}
}

func TestCorrelatedWithResidualAndAggregate(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE c.region = 'east' AND EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.amt > 30) ORDER BY c.name`)
	if len(res.Rows) != 1 || res.Rows[0][0] != "a" {
		t.Fatalf("residual + semi: %+v", res.Rows)
	}

	res = mustExec(t, e, `SELECT c.region, COUNT(*) FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id) GROUP BY c.region ORDER BY c.region`)
	if len(res.Rows) != 2 || res.Rows[0][0] != "east" || res.Rows[0][1] != int64(1) || res.Rows[1][0] != "west" || res.Rows[1][1] != int64(1) {
		t.Fatalf("semi under GROUP BY: %+v", res.Rows)
	}
}

func TestCorrelatedSubFilter(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id IN (SELECT o.cust FROM ord o WHERE o.region = c.region AND o.amt < 100) ORDER BY c.name`)
	// Sub filter amt < 100 keeps ords 2 (1,east) and 4 (2,east); region correlation: a matches, b does not.
	if len(res.Rows) != 1 || res.Rows[0][0] != "a" {
		t.Fatalf("IN with correlation in sub filter: %+v", res.Rows)
	}
}

func TestCorrelatedOverJoinQuery(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c JOIN ord o ON o.cust = c.id WHERE EXISTS (SELECT 1 FROM ord o2 WHERE o2.cust = c.id AND o2.amt > 150) ORDER BY c.name`)
	// Only b has an order over 150 (ord 3); the join then duplicates it per matching ord (3, 4).
	if len(res.Rows) != 2 || res.Rows[0][0] != "b" || res.Rows[1][0] != "b" {
		t.Fatalf("semi over join: %+v", res.Rows)
	}
}

func TestCorrelatedUnsupportedShapes(t *testing.T) {
	e := decorTestEngine(t)

	mustFail(t, e, `SELECT c.name FROM cust c WHERE c.id > (SELECT MIN(o.amt) FROM ord o WHERE o.cust = c.id)`,
		"top-level AND predicates")
	mustFail(t, e, `SELECT c.name FROM cust c WHERE c.region = 'east' OR EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id)`,
		"top-level AND predicates")
	mustFail(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.amt > c.id - 1)`,
		"only col = col equality")
	mustFail(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT o.cust, COUNT(*) FROM ord o WHERE o.cust = c.id GROUP BY o.cust)`,
		"single-table SELECT without")
	mustFail(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = c.id AND o.amt IN (SELECT o2.amt FROM ord o2 WHERE o2.cust = c.id))`,
		"nested subqueries")
}

func TestUncorrelatedSubqueriesStillFold(t *testing.T) {
	e := decorTestEngine(t)

	res := mustExec(t, e, `SELECT c.name FROM cust c WHERE c.id IN (SELECT o.cust FROM ord o WHERE o.amt > 500) ORDER BY c.name`)
	// Only ord 5 (cust 9, orphan) and ord 6 (NULL) qualify → no cust rows.
	if len(res.Rows) != 0 {
		t.Fatalf("uncorrelated IN: %+v", res.Rows)
	}

	plan, err := e.Explain(`SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = 1)`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan, "SemiJoin") {
		t.Fatalf("uncorrelated EXISTS must fold to a literal:\n%s", plan)
	}
	res = mustExec(t, e, `SELECT c.name FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust = 1) ORDER BY c.name`)
	if len(res.Rows) != 4 {
		t.Fatalf("folded EXISTS: %+v", res.Rows)
	}
}
