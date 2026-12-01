package sql

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/vibe/distributed-sql-db/internal/lsm"
	"github.com/vibe/distributed-sql-db/internal/mvcc"
)

// TPC-B-like workload (2.4.9): four tables, five statements per transaction,
// all point operations. Scale: 10 branches, 100 tellers, 1000 accounts.
// Each iteration = one TPC-B "transaction":
//
//	UPDATE branches SET bbalance = bbalance + delta WHERE bid = :bid
//	UPDATE tellers  SET tbalance = tbalance + delta WHERE tid = :tid
//	UPDATE accounts SET abalance = abalance + delta WHERE aid = :aid
//	INSERT INTO history (hid, tid, bid, aid, delta) VALUES (...)
//	SELECT abalance FROM accounts WHERE aid = :aid
//
// Each statement autocommits (single-statement atomicity via the MVCC layer);
// multi-statement transactions are documented as future work in SQL.md.
func benchEngine(b *testing.B) *Engine {
	b.Helper()
	db, err := mvcc.Open(lsm.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	e, err := Open(db)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { e.Close() })

	mustBenchExec(b, e, "CREATE TABLE branches (bid INT PRIMARY KEY, bname TEXT, bbalance INT)")
	mustBenchExec(b, e, "CREATE TABLE tellers (tid INT PRIMARY KEY, tname TEXT, tbalance INT)")
	mustBenchExec(b, e, "CREATE TABLE accounts (aid INT PRIMARY KEY, aname TEXT, abalance INT)")
	mustBenchExec(b, e, "CREATE TABLE history (hid INT PRIMARY KEY, tid INT, bid INT, aid INT, delta INT)")

	for bid := 1; bid <= 10; bid++ {
		mustBenchExec(b, e, fmt.Sprintf(
			"INSERT INTO branches (bid, bname, bbalance) VALUES (%d, 'branch-%d', 0)", bid, bid))
	}
	for tid := 1; tid <= 100; tid++ {
		mustBenchExec(b, e, fmt.Sprintf(
			"INSERT INTO tellers (tid, tname, tbalance) VALUES (%d, 'teller-%d', 0)", tid, tid))
	}
	for aid := 1; aid <= 1000; aid++ {
		mustBenchExec(b, e, fmt.Sprintf(
			"INSERT INTO accounts (aid, aname, abalance) VALUES (%d, 'account-%d', 0)", aid, aid))
	}
	return e
}

func BenchmarkTPCB(b *testing.B) {
	e := benchEngine(b)
	rng := rand.New(rand.NewSource(42))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		aid := rng.Intn(1000) + 1
		tid := rng.Intn(100) + 1
		bid := (aid-1)%10 + 1
		delta := rng.Intn(2000) - 1000
		mustBenchExec(b, e, fmt.Sprintf(
			"UPDATE branches SET bbalance = bbalance + %d WHERE bid = %d", delta, bid))
		mustBenchExec(b, e, fmt.Sprintf(
			"UPDATE tellers SET tbalance = tbalance + %d WHERE tid = %d", delta, tid))
		mustBenchExec(b, e, fmt.Sprintf(
			"UPDATE accounts SET abalance = abalance + %d WHERE aid = %d", delta, aid))
		mustBenchExec(b, e, fmt.Sprintf(
			"INSERT INTO history (hid, tid, bid, aid, delta) VALUES (%d, %d, %d, %d, %d)",
			i+1, tid, bid, aid, delta))
		res, err := e.Exec(fmt.Sprintf("SELECT abalance FROM accounts WHERE aid = %d", aid))
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Rows) != 1 {
			b.Fatalf("point read lost: aid=%d", aid)
		}
	}
}

func BenchmarkTPCBIndexedHistory(b *testing.B) {
	e := benchEngine(b)
	mustBenchExec(b, e, "CREATE INDEX i_history_aid ON history(aid)")

	rng := rand.New(rand.NewSource(7))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		aid := rng.Intn(1000) + 1
		mustBenchExec(b, e, fmt.Sprintf(
			"INSERT INTO history (hid, tid, bid, aid, delta) VALUES (%d, 1, 1, %d, 1)", i+1, aid))
		res, err := e.Exec(fmt.Sprintf("SELECT hid FROM history WHERE aid = %d", aid))
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Rows) == 0 {
			b.Fatalf("indexed read lost: aid=%d", aid)
		}
	}
}

func mustBenchExec(b *testing.B, e *Engine, q string) *Result {
	b.Helper()
	res, err := e.Exec(q)
	if err != nil {
		b.Fatalf("exec %q: %v", q, err)
	}
	return res
}
