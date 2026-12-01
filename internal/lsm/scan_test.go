package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func keyFmt(i int) string { return fmt.Sprintf("key%04d", i) }

func keyIdx(k string) int {
	i, err := strconv.Atoi(strings.TrimPrefix(k, "key"))
	if err != nil {
		return -1
	}
	return i
}

func collectScan(t *testing.T, db *DB, lo, hi string) []string {
	t.Helper()
	var got []string
	var l, h []byte
	if lo != "" {
		l = []byte(lo)
	}
	if hi != "" {
		h = []byte(hi)
	}
	err := db.Scan(l, h, func(k, v []byte) bool {
		got = append(got, string(k)+"="+string(v))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestScanMemtableOnly(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()
	for _, k := range []string{"b", "a", "d", "c"} {
		if err := db.Put([]byte(k), []byte("v"+k)); err != nil {
			t.Fatal(err)
		}
	}
	got := collectScan(t, db, "", "")
	want := []string{"a=va", "b=vb", "c=vc", "d=vd"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if g := collectScan(t, db, "b", "d"); !slices.Equal(g, []string{"b=vb", "c=vc"}) {
		t.Fatalf("bounded scan wrong: %v", g)
	}
	if g := collectScan(t, db, "x", "a"); len(g) != 0 {
		t.Fatalf("empty range must yield nothing, got %v", g)
	}
}

func TestScanAcrossLevelsAndMemtable(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) { o.MemTableBytes = 8 * 1024 })
	defer db.Close()
	for i := 0; i < 200; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v1")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 100; i < 150; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v2")); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	err := db.Scan(nil, nil, func(k, v []byte) bool {
		n++
		want := "v1"
		if i := keyIdx(string(k)); i >= 100 && i < 150 {
			want = "v2"
		}
		if string(v) != want {
			t.Errorf("key %s value %s want %s", k, v, want)
			return false
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 200 {
		t.Fatalf("scanned %d keys, want 200", n)
	}
}

func TestScanHidesTombstones(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) { o.MemTableBytes = 8 * 1024 })
	defer db.Close()
	for i := 0; i < 100; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{10, 50, 90} {
		if err := db.Delete([]byte(keyFmt(i))); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.Scan(nil, nil, func(k, _ []byte) bool {
		for _, i := range []int{10, 50, 90} {
			if string(k) == keyFmt(i) {
				t.Errorf("deleted key %s visible in scan", k)
			}
		}
		n++
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if n != 97 {
		t.Fatalf("scanned %d keys, want 97", n)
	}
}

func TestScanYieldStop(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()
	for i := 0; i < 10; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	db.Scan(nil, nil, func(_, _ []byte) bool {
		n++
		return n < 3
	})
	if n != 3 {
		t.Fatalf("yield stop after %d, want 3", n)
	}
}

func TestScanConcurrentWithWrites(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) { o.MemTableBytes = 8 * 1024; o.L0CompactionTrigger = 2 })
	defer db.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			db.Put([]byte(keyFmt(i%500)), []byte("v"))
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		err := db.Scan(nil, nil, func(k, v []byte) bool {
			if len(k) == 0 || len(v) == 0 {
				t.Errorf("inconsistent scan entry: %q -> %q", k, v)
				return false
			}
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoveryFromFlushedSegment(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the window between WAL rotation and the L0
	// SSTable becoming durable: every record lives only in the retained
	// flushed segment. Recovery must replay it.
	if err := os.Rename(filepath.Join(dir, "wal.log"), filepath.Join(dir, "wal.log.1.flushed")); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		v, found, err := db2.Get([]byte(keyFmt(i)))
		if err != nil || !found || string(v) != "v" {
			t.Fatalf("key %d lost in flushed-segment recovery: found=%v v=%q err=%v", i, found, v, err)
		}
	}
	db2.Close()

	// After the recovered data is flushed, the segment must be removed.
	db3, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if err := db3.Flush(); err != nil {
		t.Fatal(err)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "wal.log.*.flushed"))
	if len(matches) != 0 {
		t.Fatalf("flushed segments must be removed once durable, left: %v", matches)
	}
}

func TestNoFlushedOrphansAfterFlush(t *testing.T) {
	db, dir := openTestDB(t, func(o *Options) { o.MemTableBytes = 8 * 1024 })
	defer db.Close()
	for i := 0; i < 100; i++ {
		if err := db.Put([]byte(keyFmt(i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "wal.log.*.flushed"))
	if len(matches) != 0 {
		t.Fatalf("orphan flushed segments: %v", matches)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal.log")); err != nil {
		t.Fatalf("active wal.log must exist: %v", err)
	}
}
