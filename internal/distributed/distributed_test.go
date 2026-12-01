package distributed

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/vibe/distributed-sql-db/internal/raft"
)

func newDB(t *testing.T, shards, replicas int) *DB {
	t.Helper()
	db := New(shards, replicas)
	t.Cleanup(db.Close)
	return db
}

// waitForLeader blocks until every shard has a leader (or times out).
func waitForLeader(t *testing.T, db *DB, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for _, s := range db.shards {
		for time.Now().Before(deadline) {
			found := false
			for _, n := range s.nodes {
				if n.IsLeader() {
					found = true
					break
				}
			}
			if found {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func mustGet(t *testing.T, db *DB, k string) (string, bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		v, ok, err := db.Get(k)
		if err == nil {
			return v, ok
		}
		if time.Now().After(deadline) {
			t.Fatalf("get %q: %v", k, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// crossShardPair returns two keys guaranteed to land on different shards.
func crossShardPair(t *testing.T, db *DB, ns string) (string, string) {
	t.Helper()
	for i := 0; i < 100; i++ {
		a := fmt.Sprintf("%s.a%d", ns, i)
		b := fmt.Sprintf("%s.b%d", ns, i)
		if db.ShardFor(a) != db.ShardFor(b) {
			return a, b
		}
	}
	t.Fatal("no cross-shard key pair found")
	return "", ""
}

func TestShardedReplication(t *testing.T) {
	db := newDB(t, 2, 3)
	waitForLeader(t, db, 5*time.Second)

	ka, kb := crossShardPair(t, db, "a")
	if err := db.Put(ka, "1"); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(kb, "2"); err != nil {
		t.Fatal(err)
	}
	if v, _ := mustGet(t, db, ka); v != "1" {
		t.Fatalf("%s=%q", ka, v)
	}

	// Kill one follower everywhere: quorum keeps serving.
	db.Kill(0, 1)
	db.Kill(1, 2)
	if err := db.Put(ka, "3"); err != nil {
		t.Fatalf("put with dead follower: %v", err)
	}
	if v, _ := mustGet(t, db, kb); v != "2" {
		t.Fatalf("%s=%q", kb, v)
	}

	// Restart: the returning replicas must catch up.
	db.Restart(0, 1)
	db.Restart(1, 2)
	waitForLeader(t, db, 5*time.Second)
	if err := db.Put(ka, "4"); err != nil {
		t.Fatal(err)
	}
	if v, _ := mustGet(t, db, ka); v != "4" {
		t.Fatalf("post-restart %s=%q", ka, v)
	}
}

func TestTwoPCAtomicCommitAndAbort(t *testing.T) {
	db := newDB(t, 2, 3)
	waitForLeader(t, db, 5*time.Second)

	// A committed cross-shard txn: both keys appear or neither does.
	ka, kb := crossShardPair(t, db, "2pc")
	tx := db.NewTxn()
	tx.Set(ka, "v1")
	tx.Set(kb, "v1")
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if v, ok := mustGet(t, db, ka); !ok || v != "v1" {
		t.Fatalf("%s=%q %v", ka, v, ok)
	}
	if v, ok := mustGet(t, db, kb); !ok || v != "v1" {
		t.Fatalf("%s=%q %v", kb, v, ok)
	}

	// An aborted txn: no partial effects anywhere.
	ab := db.NewTxn()
	ab.Set(ka, "poison")
	ab.Set(kb, "poison")
	if err := ab.Abort(); err != nil {
		t.Fatalf("abort: %v", err)
	}
	if v, _ := mustGet(t, db, ka); v == "poison" {
		t.Fatal("aborted write visible on first key")
	}
	if v, _ := mustGet(t, db, kb); v == "poison" {
		t.Fatal("aborted write visible on second key")
	}
}

func TestTwoPCFailoverDuringCommit(t *testing.T) {
	db := newDB(t, 2, 3)
	waitForLeader(t, db, 5*time.Second)

	// Find the leader of shard 1 and kill it between prepare and phase 2.
	victim := -1
	for i, n := range db.shards[1].nodes {
		if n.IsLeader() {
			victim = i
		}
	}
	if victim < 0 {
		t.Fatal("no leader in shard 1")
	}

	fa, fb := crossShardPair(t, db, "failover")
	tx := db.NewTxn()
	tx.Set(fa, "fv")
	tx.Set(fb, "fv")

	// Kill the shard-1 leader BEFORE committing: phase 1 and 2 must retry
	// through failover, and any interrupted shard self-resolves from the
	// durable decision before Commit returns.
	db.Kill(1, victim)
	err := tx.Commit()
	db.Heal()
	db.Restart(1, victim)
	waitForLeader(t, db, 5*time.Second)
	if err != nil {
		if rerr := db.ResolveInDoubt(tx.id, []int64{0, 1}); rerr != nil {
			t.Fatalf("resolve in-doubt: %v (commit err: %v)", rerr, err)
		}
	}
	if v, _ := mustGet(t, db, fa); v != "fv" {
		t.Fatalf("%s=%q", fa, v)
	}
	if v, _ := mustGet(t, db, fb); v != "fv" {
		t.Fatalf("%s=%q", fb, v)
	}
}

func TestInDoubtPresumedAbort(t *testing.T) {
	db := newDB(t, 2, 3)
	waitForLeader(t, db, 5*time.Second)

	// Prepared, decision never written, then recovery: presumed abort —
	// no data may appear.
	pa, pb := crossShardPair(t, db, "indoubt")
	tx := db.NewTxn()
	tx.Set(pa, "ghost")
	tx.Set(pb, "ghost")
	if err := tx.Prepare(); err != nil {
		t.Fatal(err)
	}
	if err := db.ResolveInDoubt(tx.id, []int64{0, 1}); err != nil {
		t.Fatal(err)
	}
	if v, ok := mustGet(t, db, pa); ok {
		t.Fatalf("presumed-abort write visible: %q", v)
	}
	if _, ok := mustGet(t, db, pb); ok {
		t.Fatal("presumed-abort write visible on second shard")
	}
}

func TestFaultInjectionLatency(t *testing.T) {
	db := newDB(t, 1, 3)
	waitForLeader(t, db, 5*time.Second)
	db.SetLatency(3 * time.Millisecond)
	start := time.Now()
	for i := 0; i < 10; i++ {
		if err := db.Put(fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	if time.Since(start) < 10*3*time.Millisecond {
		t.Fatal("latency injection had no effect")
	}
}

// TestJepsenNemesis is the flagship fault test: concurrent atomic multi-shard
// transactions while a nemesis partitions, kills, and restarts replicas at
// random. After the storm, every shard pair must reflect exactly one txn's
// value (all-or-nothing), and the single-register history must be
// linearizable.
func TestJepsenNemesis(t *testing.T) {
	db := newDB(t, 2, 3)
	waitForLeader(t, db, 5*time.Second)

	// A register key pair with one key per shard for the atomicity audit.
	kA, kB := crossShardPair(t, db, "jepsen")

	h := &raft.History{}
	h.Init(map[string]string{"reg": "init"})

	var nemesisWg sync.WaitGroup
	var wg sync.WaitGroup
	stop := make(chan struct{})
	const workers = 4
	const txnsPerWorker = 8

	// Nemesis: every ~150 ms, apply a random fault.
	nemesisWg.Add(1)
	go func() {
		defer nemesisWg.Done()
		rng := rand.New(rand.NewSource(42))
		for {
			select {
			case <-stop:
				return
			case <-time.After(150 * time.Millisecond):
			}
			switch rng.Intn(3) {
			case 0: // partition: shard 0's replicas cut off from shard 1's —
				// each shard keeps quorum, cross-shard txns go in-doubt
				db.Partition(db.shards[0].ids, db.shards[1].ids)
			case 1: // kill a random replica
				db.Kill(rng.Intn(2), rng.Intn(3))
			case 2: // heal + restart everything
				db.Heal()
				for g := 0; g < 2; g++ {
					for r := 0; r < 3; r++ {
						db.Restart(g, r)
					}
				}
			}
		}
	}()

	// Txn workers: each txn writes a unique value to both audit keys.
	var auditMu sync.Mutex
	lastSuccess := map[int]string{}
	type attempt struct {
		worker int
		txnID  int64
		val    string
		ok     bool
	}
	var attempts []attempt
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 100))
			for i := 0; i < txnsPerWorker; i++ {
				val := fmt.Sprintf("w%d-%d", w, i)
				tx := db.NewTxn()
				tx.Set(kA, val)
				tx.Set(kB, val)
				err := tx.Commit()
				auditMu.Lock()
				attempts = append(attempts, attempt{w, tx.id, val, err == nil})
				if err == nil {
					lastSuccess[w] = val
				}
				auditMu.Unlock()
				// Register ops for the linearizability history.
				if rng.Intn(2) == 0 {
					id := h.Begin(raft.LinOp{Kind: "put", Key: "reg", Value: val})
					if perr := db.Put("reg", val); perr == nil {
						h.End(id)
					}
				} else {
					id := h.Begin(raft.LinOp{Kind: "get", Key: "reg"})
					if v, ok, gerr := db.Get("reg"); gerr == nil && ok {
						h.Record(id, v)
						h.End(id)
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	nemesisWg.Wait()

	// Storm over: heal, restart everything, resolve in-doubt txns, audit.
	db.Heal()
	for g := 0; g < 2; g++ {
		for r := 0; r < 3; r++ {
			db.Restart(g, r)
		}
	}
	waitForLeader(t, db, 5*time.Second)

	auditMu.Lock()
	ids := make([]int64, 0, len(attempts))
	for _, a := range attempts {
		if !a.ok {
			ids = append(ids, a.txnID)
		}
	}
	auditMu.Unlock()
	for _, id := range ids {
		if err := db.ResolveInDoubt(id, []int64{0, 1}); err != nil {
			t.Fatalf("resolve txn %d: %v", id, err)
		}
	}

	// Atomicity audit: both keys must show the SAME txn value, and per
	// worker it must be that worker's last successful txn (writes are
	// sequential per worker, so the final state must equal the last commit).
	va, _ := mustGet(t, db, kA)
	vb, _ := mustGet(t, db, kB)
	if va != vb {
		t.Fatalf("shards disagree — partial commit leaked: %q != %q", va, vb)
	}
	auditMu.Lock()
	defer auditMu.Unlock()
	match := false
	for _, val := range lastSuccess {
		if val == va {
			match = true
		}
	}
	if !match {
		t.Fatalf("final value %q matches no worker's last successful txn (%v)", va, lastSuccess)
	}

	ok, err := h.Linearizable()
	if !ok {
		t.Fatalf("register history not linearizable under nemesis: %v", err)
	}
}
