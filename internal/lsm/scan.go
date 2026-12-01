package lsm

import (
	"os"

	"github.com/vibe/distributed-sql-db/internal/skiplist"
	"github.com/vibe/distributed-sql-db/internal/sstable"
)

// memIter adapts a snapshot of memtable entries to entryIter.
type memIter struct {
	entries []skiplist.Entry
	i       int
}

func (it *memIter) Next() bool {
	if it.i >= len(it.entries) {
		return false
	}
	it.i++
	return true
}

func (it *memIter) Cur() sstable.Entry {
	e := it.entries[it.i-1]
	return sstable.Entry{Key: e.Key, Value: e.Value, Seq: e.Seq}
}

func (it *memIter) Err() error { return nil }

// rangeFileIter filters one SSTable's stream to [lo, hi).
type rangeFileIter struct {
	it     *fileIter
	lo, hi []byte
	peeked *sstable.Entry
}

func (it *rangeFileIter) inRange(k []byte) bool {
	if it.lo != nil && keyCmp(k, it.lo) < 0 {
		return false
	}
	if it.hi != nil && keyCmp(k, it.hi) >= 0 {
		return false
	}
	return true
}

func (it *rangeFileIter) Next() bool {
	for it.it.Next() {
		e := it.it.Cur()
		if it.hi != nil && keyCmp(e.Key, it.hi) >= 0 {
			return false
		}
		if !it.inRange(e.Key) {
			continue
		}
		it.peeked = &e
		return true
	}
	return false
}

func (it *rangeFileIter) Cur() sstable.Entry { return *it.peeked }

func (it *rangeFileIter) Err() error { return it.it.Err() }

// Scan yields every live key in [lo, hi) in key order with its newest value,
// merging the memtable with all SSTables (max sequence wins, tombstones
// hidden). nil lo starts from the smallest key; nil hi scans to the end.
// Returning false from yield stops the scan. The memtable is sampled under a
// short read lock; SSTable iteration is lock-free against the version
// snapshot, so concurrent writes during a scan are either included or not —
// each key is yielded exactly once with one consistent value.
func (db *DB) Scan(lo, hi []byte, yield func(key, value []byte) bool) error {
	if db.closed.Load() {
		return os.ErrClosed
	}
	if lo != nil && hi != nil && keyCmp(lo, hi) >= 0 {
		return nil
	}

	db.mu.RLock()
	var memEntries []skiplist.Entry
	db.mem.AscendGreaterOrEqual(lo, func(e skiplist.Entry) bool {
		if hi != nil && keyCmp(e.Key, hi) >= 0 {
			return false
		}
		memEntries = append(memEntries, e)
		return true
	})
	db.mu.RUnlock()

	ver := db.version.Load()
	iters := []entryIter{&memIter{entries: memEntries}}
	for lvl := range ver.levels {
		for _, m := range ver.levels[lvl] {
			if hi != nil && keyCmp(m.minKey, hi) >= 0 {
				continue
			}
			if lo != nil && keyCmp(m.maxKey, lo) < 0 {
				continue
			}
			iters = append(iters, &rangeFileIter{it: newFileIter(m.reader), lo: lo, hi: hi})
		}
	}

	m := newMergeIter(iters)
	var lastKey []byte
	for m.Next() {
		e := m.Cur()
		if lastKey != nil && keyCmp(e.Key, lastKey) == 0 {
			continue // shadowed older version of an already-decided key
		}
		lastKey = append(lastKey[:0], e.Key...)
		if hi != nil && keyCmp(e.Key, hi) >= 0 {
			break
		}
		if e.Value == nil {
			continue // newest version is a tombstone: key is absent
		}
		if !yield(e.Key, e.Value) {
			break
		}
	}
	return m.err
}
