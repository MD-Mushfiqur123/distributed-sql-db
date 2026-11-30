package lsm

import (
	"bytes"
	"fmt"
	"testing"
	"time"
)

func openTestDB(t *testing.T, mutate func(*Options)) (*DB, string) {
	t.Helper()
	opts := DefaultOptions(t.TempDir())
	if mutate != nil {
		mutate(&opts)
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	return db, opts.Dir
}

func TestPutGetDelete(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()

	for i := 0; i < 100; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 100; i++ {
		v, ok, err := db.Get([]byte(fmt.Sprintf("k%03d", i)))
		if err != nil || !ok || !bytes.Equal(v, []byte(fmt.Sprintf("v%03d", i))) {
			t.Fatalf("get k%03d = %q ok=%v err=%v", i, v, ok, err)
		}
	}
	if _, ok, _ := db.Get([]byte("missing")); ok {
		t.Fatal("expected miss")
	}
	if err := db.Delete([]byte("k050")); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := db.Get([]byte("k050")); ok {
		t.Fatal("tombstoned key must not be found")
	}
}

func TestOverwrite(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()
	db.Put([]byte("k"), []byte("v1"))
	db.Put([]byte("k"), []byte("v2"))
	v, ok, _ := db.Get([]byte("k"))
	if !ok || !bytes.Equal(v, []byte("v2")) {
		t.Fatalf("overwrite: %q ok=%v", v, ok)
	}
}

func TestFlushAndReadFromSSTable(t *testing.T) {
	db, _ := openTestDB(t, nil)
	defer db.Close()
	for i := 0; i < 200; i++ {
		if err := db.Put([]byte(fmt.Sprintf("key%04d", i)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	v := db.version.Load()
	if len(v.levels[0]) != 1 {
		t.Fatalf("expected 1 L0 table, got %d", len(v.levels[0]))
	}
	if db.mem.Len() != 0 {
		t.Fatalf("memtable not cleared: %d", db.mem.Len())
	}
	for i := 0; i < 200; i++ {
		_, ok, err := db.Get([]byte(fmt.Sprintf("key%04d", i)))
		if err != nil || !ok {
			t.Fatalf("post-flush get key%04d ok=%v err=%v", i, ok, err)
		}
	}
	if _, ok, _ := db.Get([]byte("key0999")); ok {
		t.Fatal("absent key found after flush")
	}
}

func TestReopenReplaysWAL(t *testing.T) {
	db, dir := openTestDB(t, nil)
	for i := 0; i < 50; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%02d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	db2, err := Open(DefaultOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for i := 0; i < 50; i++ {
		v, ok, err := db2.Get([]byte(fmt.Sprintf("k%02d", i)))
		if err != nil || !ok || !bytes.Equal(v, []byte("v")) {
			t.Fatalf("recovery lost k%02d: ok=%v v=%q err=%v", i, ok, v, err)
		}
	}
}

func TestReopenAfterFlush(t *testing.T) {
	db, dir := openTestDB(t, nil)
	for i := 0; i < 100; i++ {
		db.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v"))
	}
	db.Flush()
	db.Put([]byte("k000"), []byte("updated"))
	db.Close()

	db2, err := Open(DefaultOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	v, ok, _ := db2.Get([]byte("k000"))
	if !ok || !bytes.Equal(v, []byte("updated")) {
		t.Fatalf("post-flush update lost: %q", v)
	}
	for i := 1; i < 100; i++ {
		if _, ok, _ := db2.Get([]byte(fmt.Sprintf("k%03d", i))); !ok {
			t.Fatalf("k%03d lost", i)
		}
	}
}

func TestCompactionDropsShadowedVersions(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) {
		o.MemTableBytes = 8 * 1024
		o.L0CompactionTrigger = 2
		o.BaseLevelBytes = 16 * 1024
	})
	defer db.Close()

	for round := 0; round < 20; round++ {
		for i := 0; i < 1000; i++ {
			if err := db.Put([]byte(fmt.Sprintf("key%04d", i)), []byte(fmt.Sprintf("round%02d", round))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !db.waitForCompactions(5 * time.Second) {
		if err := db.CompactionError(); err != nil {
			t.Fatalf("background compaction failed: %v", err)
		}
		t.Fatal("expected compactions to run")
	}
	for i := 0; i < 1000; i++ {
		v, ok, err := db.Get([]byte(fmt.Sprintf("key%04d", i)))
		if err != nil || !ok || !bytes.Equal(v, []byte("round19")) {
			t.Fatalf("key%04d = %q ok=%v err=%v (want round19)", i, v, ok, err)
		}
	}
	_, _, _, comp := db.Stats()
	t.Logf("compactions=%d read=%dKiB written=%dKiB files dropped=%d created=%d",
		comp.Invocations, comp.BytesRead>>10, comp.BytesWritten>>10,
		comp.FilesDropped, comp.FilesCreated)
}

func TestTombstonesExhaustAtBottomLevel(t *testing.T) {
	db, _ := openTestDB(t, func(o *Options) {
		o.MemTableBytes = 8 * 1024
		o.L0CompactionTrigger = 2
		o.BaseLevelBytes = 16 * 1024
		o.MaxLevels = 4
	})
	defer db.Close()

	for i := 0; i < 500; i++ {
		db.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v"))
	}
	for i := 0; i < 500; i++ {
		db.Delete([]byte(fmt.Sprintf("k%03d", i)))
	}
	for i := 0; i < 64; i++ {
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// Push data down until everything reaches the bottom level.
	for i := 0; i < 50; i++ {
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		db.Put([]byte("sentinel"), []byte("s"))
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 500; i++ {
		if _, ok, _ := db.Get([]byte(fmt.Sprintf("k%03d", i))); ok {
			t.Fatalf("k%03d resurfaced after delete cascade", i)
		}
	}
	if _, ok, _ := db.Get([]byte("sentinel")); !ok {
		t.Fatal("sentinel lost")
	}
}
