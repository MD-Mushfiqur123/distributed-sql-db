package mvcc

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/vibe/distributed-sql-db/internal/lsm"
)

func openMVCC(t *testing.T, mutate func(*lsm.Options)) *DB {
	t.Helper()
	opts := lsm.DefaultOptions(t.TempDir())
	if mutate != nil {
		mutate(&opts)
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustCommit(t *testing.T, db *DB, iso Iso, ops ...func(*Txn)) {
	t.Helper()
	txn := db.Begin(iso)
	for _, op := range ops {
		op(txn)
	}
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestBasicLifecycle(t *testing.T) {
	db := openMVCC(t, nil)

	txn := db.Begin(Snapshot)
	if _, found, _ := txn.Get([]byte("k")); found {
		t.Fatal("empty store must miss")
	}
	if err := txn.Put([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	v, found, _ := txn.Get([]byte("k"))
	if !found || string(v) != "v1" {
		t.Fatalf("read-your-writes failed: %q %v", v, found)
	}
	other := db.Begin(Snapshot)
	if _, found, _ := other.Get([]byte("k")); found {
		t.Fatal("uncommitted write must be invisible to others")
	}
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put([]byte("k"), []byte("x")); !errors.Is(err, ErrFinished) {
		t.Fatalf("post-commit op must fail with ErrFinished, got %v", err)
	}
	v, found, _ = other.Get([]byte("k"))
	if found {
		t.Fatalf("snapshot started before commit must not see it, got %q", v)
	}
	fresh := db.Begin(Snapshot)
	v, found, _ = fresh.Get([]byte("k"))
	if !found || string(v) != "v1" {
		t.Fatalf("committed write must be visible: %q %v", v, found)
	}
}

func TestRollbackDiscards(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v0")) })

	txn := db.Begin(Snapshot)
	txn.Put([]byte("k"), []byte("v1"))
	txn.Delete([]byte("k"))
	txn.Rollback()
	if err := txn.Commit(); !errors.Is(err, ErrFinished) {
		t.Fatalf("rollback then commit must fail: %v", err)
	}

	reader := db.Begin(Snapshot)
	v, found, _ := reader.Get([]byte("k"))
	if !found || string(v) != "v0" {
		t.Fatalf("rollback lost the old value: %q %v", v, found)
	}
}

func TestDeleteVisibility(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v1")) })
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Delete([]byte("k")) })

	fresh := db.Begin(Snapshot)
	if _, found, _ := fresh.Get([]byte("k")); found {
		t.Fatal("delete must hide the key")
	}

	old := db.Begin(ReadCommitted)
	if _, found, _ := old.Get([]byte("k")); found {
		t.Fatal("delete must hide the key at any snapshot")
	}
}

func TestReadCommittedNonRepeatableRead(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v1")) })

	txn := db.Begin(ReadCommitted)
	if v, _, _ := txn.Get([]byte("k")); string(v) != "v1" {
		t.Fatalf("first read: %q", v)
	}
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v2")) })
	if v, _, _ := txn.Get([]byte("k")); string(v) != "v2" {
		t.Fatalf("read-committed must see the newer value, got %q", v)
	}
}

func TestSnapshotIsolation(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v1")) })

	txn := db.Begin(Snapshot)
	if v, _, _ := txn.Get([]byte("k")); string(v) != "v1" {
		t.Fatalf("first read: %q", v)
	}
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v2")) })
	if v, _, _ := txn.Get([]byte("k")); string(v) != "v1" {
		t.Fatalf("snapshot must stay at v1 (non-repeatable read prevented), got %q", v)
	}
	txn.Rollback()

	fresh := db.Begin(Snapshot)
	if v, _, _ := fresh.Get([]byte("k")); string(v) != "v2" {
		t.Fatalf("new snapshot must see v2, got %q", v)
	}
}

func TestWriteWriteConflict(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("k"), []byte("v0")) })

	a := db.Begin(Snapshot)
	b := db.Begin(Snapshot)
	a.Put([]byte("k"), []byte("a"))
	b.Put([]byte("k"), []byte("b"))
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	err := b.Commit()
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("first-committer-wins must abort b, got %v", err)
	}
}

func TestWriteSkewSnapshotAllowsSerializablePrevents(t *testing.T) {
	// Doctors on call: each reads the other's flag, sets own. Under snapshot
	// isolation both commit (write skew, anomaly); under serializable the
	// second aborts.
	for _, iso := range []Iso{Snapshot, Serializable} {
		db := openMVCC(t, nil)
		mustCommit(t, db, Snapshot, func(txn *Txn) {
			txn.Put([]byte("alice"), []byte("on"))
			txn.Put([]byte("bob"), []byte("off"))
		})

		a := db.Begin(iso)
		b := db.Begin(iso)
		if v, _, _ := a.Get([]byte("bob")); string(v) != "off" {
			t.Fatal("a must read bob=off")
		}
		if v, _, _ := b.Get([]byte("alice")); string(v) != "on" {
			t.Fatal("b must read alice=on")
		}
		a.Put([]byte("alice"), []byte("off"))
		b.Put([]byte("bob"), []byte("off"))
		if err := a.Commit(); err != nil {
			t.Fatalf("iso=%v: first commit must succeed: %v", iso, err)
		}
		err := b.Commit()
		if iso == Snapshot && err != nil {
			t.Fatalf("iso=snapshot: write skew must be allowed, got %v", err)
		}
		if iso == Serializable && !errors.Is(err, ErrConflict) {
			t.Fatalf("iso=serializable: write skew must abort, got %v", err)
		}
	}
}

func TestLostUpdateSerializablePrevents(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("ctr"), []byte("0")) })

	a := db.Begin(Serializable)
	b := db.Begin(Serializable)
	if _, _, err := a.Get([]byte("ctr")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Get([]byte("ctr")); err != nil {
		t.Fatal(err)
	}
	a.Put([]byte("ctr"), []byte("1"))
	b.Put([]byte("ctr"), []byte("2"))
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("lost update must be prevented, got %v", err)
	}
}

func TestGCKeepsReadableVersions(t *testing.T) {
	db := openMVCC(t, nil)
	for i := 0; i < 5; i++ {
		mustCommit(t, db, Snapshot, func(txn *Txn) {
			txn.Put([]byte("k"), []byte(fmt.Sprintf("v%d", i)))
		})
	}

	old := db.Begin(Snapshot)

	dropped, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if dropped == 0 {
		t.Fatal("GC must drop expired versions")
	}

	fresh := db.Begin(Snapshot)
	if v, found, _ := fresh.Get([]byte("k")); !found || string(v) != "v4" {
		t.Fatalf("GC must keep the newest version, got %q found=%v", v, found)
	}
	if v, found, _ := old.Get([]byte("k")); !found || string(v) != "v4" {
		t.Fatalf("old snapshot must resolve to the kept version, got %q", v)
	}
	old.Rollback()

	dir := db.Dir()
	db.Close()
	db2, err := Open(lsm.DefaultOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, active := db2.Stats(); active != 0 {
		t.Fatalf("reopened store must have no active snapshots, got %d", active)
	}
	reopen := db2.Begin(Snapshot)
	if v, found, _ := reopen.Get([]byte("k")); !found || string(v) != "v4" {
		t.Fatalf("value must survive reopen after GC, got %q found=%v", v, found)
	}
}

func TestConcurrentSerializableIncrements(t *testing.T) {
	db := openMVCC(t, nil)
	mustCommit(t, db, Snapshot, func(txn *Txn) { txn.Put([]byte("ctr"), []byte("0")) })

	const workers, iters = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				for {
					txn := db.Begin(Serializable)
					v, found, err := txn.Get([]byte("ctr"))
					if err != nil || !found {
						errs <- err
						return
					}
					var n int
					fmt.Sscanf(string(v), "%d", &n)
					txn.Put([]byte("ctr"), []byte(fmt.Sprintf("%d", n+1)))
					if err := txn.Commit(); err == nil {
						break
					} else if !errors.Is(err, ErrConflict) {
						errs <- err
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	fresh := db.Begin(Snapshot)
	v, found, _ := fresh.Get([]byte("ctr"))
	if !found || string(v) != fmt.Sprint(workers*iters) {
		t.Fatalf("serializable increments lost updates: ctr=%q want %d", v, workers*iters)
	}
}

func TestConcurrentMixedWorkload(t *testing.T) {
	db := openMVCC(t, func(o *lsm.Options) { o.MemTableBytes = 16 * 1024 })
	mustCommit(t, db, Snapshot, func(txn *Txn) {
		for i := 0; i < 50; i++ {
			txn.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v0"))
		}
	})

	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				txn := db.Begin(Snapshot)
				k := fmt.Sprintf("k%03d", (w*i+i)%50)
				if _, _, err := txn.Get([]byte(k)); err != nil {
					t.Errorf("get: %v", err)
					return
				}
				txn.Put([]byte(k), []byte(fmt.Sprintf("w%d", w)))
				if err := txn.Commit(); err != nil && !errors.Is(err, ErrConflict) {
					t.Errorf("commit: %v", err)
					return
				}
			}
		}(w)
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				txn := db.Begin(Snapshot)
				if _, _, err := txn.Get([]byte(fmt.Sprintf("k%03d", i%50))); err != nil {
					t.Errorf("reader get: %v", err)
					return
				}
				txn.Rollback()
			}
		}()
	}
	wg.Wait()
}
