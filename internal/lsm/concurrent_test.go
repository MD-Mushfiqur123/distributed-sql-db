package lsm

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// TestConcurrentWritersGroupCommit verifies that concurrent writers with
// per-write durability (Options.Sync) all land: the group-commit coordinator
// must never release a writer before its record is fsync'd.
func TestConcurrentWritersGroupCommit(t *testing.T) {
	db, dir := openTestDB(t, func(o *Options) { o.Sync = true })

	const workers = 8
	const perWorker = 150
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				k := fmt.Sprintf("w%dk%04d", w, i)
				if err := db.Put([]byte(k), []byte("v"+k)); err != nil {
					t.Errorf("put %s: %v", k, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	db.Close()

	db2, err := Open(DefaultOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			k := fmt.Sprintf("w%dk%04d", w, i)
			v, ok, err := db2.Get([]byte(k))
			if err != nil || !ok || !bytes.Equal(v, []byte("v"+k)) {
				t.Fatalf("recovery lost %s: ok=%v v=%q err=%v", k, ok, v, err)
			}
		}
	}
}

// TestConcurrentReadWriteMixes hammers the engine with parallel writers and
// readers; readers must never observe torn values or phantom hits.
func TestConcurrentReadWriteMixes(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()

	const workers = 6
	const perWorker = 300
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				k := fmt.Sprintf("key%06d", w*perWorker+i)
				if err := db.Put([]byte(k), []byte("val"+k)); err != nil {
					t.Errorf("put: %v", err)
					return
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for i := 0; i < perWorker*workers; i++ {
				k := fmt.Sprintf("key%06d", i)
				v, ok, err := db.Get([]byte(k))
				if err != nil {
					t.Errorf("get: %v", err)
					return
				}
				if ok && !bytes.Equal(v, []byte("val"+k)) {
					t.Errorf("torn read for %s: %q", k, v)
					return
				}
			}
		}(r)
	}
	wg.Wait()

	// Final state: every key present with its unique value.
	for i := 0; i < workers*perWorker; i++ {
		k := fmt.Sprintf("key%06d", i)
		v, ok, err := db.Get([]byte(k))
		if err != nil || !ok || !bytes.Equal(v, []byte("val"+k)) {
			t.Fatalf("final %s: ok=%v v=%q err=%v", k, ok, v, err)
		}
	}
	if err := db.CompactionError(); err != nil {
		t.Fatalf("background compaction failed: %v", err)
	}
}

// TestThrottleBackpressure drives L0 past the backpressure threshold and
// verifies writes still all succeed (they block until the compactor drains).
func TestThrottleBackpressure(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) {
		o.MemTableBytes = 16 * 1024
		o.L0CompactionTrigger = 2
	})
	defer db.Close()

	for i := 0; i < 5000; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	v := db.version.Load()
	if len(v.levels[0]) >= 2*db.opts.l0Trigger() {
		t.Fatalf("backpressure failed: L0 grew to %d files", len(v.levels[0]))
	}
	for i := 0; i < 5000; i++ {
		if _, ok, _ := db.Get([]byte(fmt.Sprintf("k%05d", i))); !ok {
			t.Fatalf("k%05d lost", i)
		}
	}
	if err := db.CompactionError(); err != nil {
		t.Fatalf("background compaction failed: %v", err)
	}
}
