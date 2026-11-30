package lsm

import (
	"encoding/binary"
	"sync"
	"testing"
	"time"
)

func TestGroupCommitBatching(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.Sync = true
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	val := make([]byte, 100)
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 8)
			for i := 0; i < 2000; i++ {
				binary.LittleEndian.PutUint64(buf, uint64(i))
				if err := db.Put(buf, val); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	dur := time.Since(start)
	syncs := db.syncs()
	t.Logf("16000 durable puts in %s → %.0f ops/s, fsyncs=%d, records/fsync=%.2f",
		dur.Round(time.Millisecond), 16000/dur.Seconds(), syncs, float64(16000)/float64(syncs))
	if syncs >= 16000 {
		t.Fatal("group commit did not batch any fsyncs")
	}
}
