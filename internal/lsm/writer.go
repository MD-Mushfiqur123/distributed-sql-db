package lsm

import (
	"os"

	"github.com/vibe/distributed-sql-db/internal/wal"
)

// writeReq is one queued operation for the writer goroutine. All WAL
// appends and memtable mutations flow through a single goroutine so that
// (a) record order in the WAL equals memtable order, (b) fsyncs are batched
// group-commit style — every fsync covers all records drained in the batch —
// and (c) client writes never issue syscalls that contend with an in-flight
// fsync on the log file (the kernel serializes write() against fsync() on
// the same inode, which makes per-writer appends unbatchable).
type writeReq struct {
	t       wal.Type
	key     []byte
	value   []byte
	flush   bool
	durable bool
	resp    chan error // buffered, exactly one send
}

// maxBatch bounds the number of requests coalesced into one fsync group.
const maxBatch = 4096

func (db *DB) enqueue(r *writeReq) error {
	if db.closed.Load() {
		return os.ErrClosed
	}
	select {
	case db.writeQ <- r:
	case <-db.done:
		return os.ErrClosed
	}
	select {
	case err := <-r.resp:
		return err
	case <-db.done:
		select {
		case err := <-r.resp:
			return err
		default:
			return os.ErrClosed
		}
	}
}

// writerLoop owns the WAL file, the memtable, and the flush path.
func (db *DB) writerLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.done:
			db.drainAndExit()
			return
		case r := <-db.writeQ:
			if r.flush {
				db.mu.Lock()
				err := db.flushLocked()
				db.mu.Unlock()
				r.resp <- err
				continue
			}
			db.processBatch(r)
		}
	}
}

// drainAndExit processes whatever was already accepted, then exits.
func (db *DB) drainAndExit() {
	for {
		select {
		case r := <-db.writeQ:
			if r.flush {
				db.mu.Lock()
				err := db.flushLocked()
				db.mu.Unlock()
				r.resp <- err
				continue
			}
			db.processBatch(r)
		default:
			return
		}
	}
}

// processBatch appends a drained group of requests with one write pass,
// performs at most one fsync for all durable members, and runs any flush
// requests afterwards (rotation re-syncs the old file, covering everything).
func (db *DB) processBatch(first *writeReq) {
	batch := append(make([]*writeReq, 0, 16), first)
drain:
	for len(batch) < maxBatch {
		select {
		case r := <-db.writeQ:
			batch = append(batch, r)
		default:
			break drain
		}
	}

	var durable []*writeReq
	var flushReqs []*writeReq
	db.mu.Lock()
	var maxOff int64
	for _, r := range batch {
		if r.flush {
			flushReqs = append(flushReqs, r)
			continue
		}
		if err := db.log.Append(r.t, r.key, r.value, false); err != nil {
			r.resp <- err
			continue
		}
		db.mem.Insert(r.key, r.value)
		if r.durable {
			durable = append(durable, r)
			if off := db.log.Offset(); off > maxOff {
				maxOff = off
			}
		} else {
			r.resp <- nil
		}
	}
	needFlush := db.mem.Size() >= db.opts.memTableBytes()
	db.mu.Unlock()

	if len(durable) > 0 {
		db.syncCount.Add(1)
		err := db.log.Sync()
		for _, r := range durable {
			r.resp <- err
		}
		if err != nil {
			return
		}
	}

	for _, r := range flushReqs {
		db.mu.Lock()
		err := db.flushLocked()
		db.mu.Unlock()
		r.resp <- err
	}

	if needFlush && len(flushReqs) == 0 {
		db.mu.Lock()
		if err := db.flushLocked(); err != nil {
			db.recordErr(err)
		}
		db.mu.Unlock()
	}
}

// recordErr captures the first background error (compaction or inline
// flush) so failures are observable via CompactionError instead of lost.
func (db *DB) recordErr(err error) {
	if err == nil {
		return
	}
	db.statsMu.Lock()
	if db.compactionEr == nil {
		db.compactionEr = err
	}
	db.statsMu.Unlock()
}

// Put stores key → value; with Options.Sync the write is durable when Put
// returns. Concurrent durable writes share fsyncs via group commit.
func (db *DB) Put(key, value []byte) error {
	return db.write(wal.TypePut, key, value)
}

// Delete writes a tombstone for key.
func (db *DB) Delete(key []byte) error {
	return db.write(wal.TypeDelete, key, nil)
}

func (db *DB) write(t wal.Type, key, value []byte) error {
	if db.closed.Load() {
		return os.ErrClosed
	}
	db.throttle()
	return db.enqueue(&writeReq{
		t:       t,
		key:     key,
		value:   value,
		durable: db.opts.Sync,
		resp:    make(chan error, 1),
	})
}

// Flush writes the current memtable to an L0 SSTable and rotates the WAL.
func (db *DB) Flush() error {
	db.throttle()
	return db.enqueue(&writeReq{flush: true, resp: make(chan error, 1)})
}

// syncs reports fsyncs performed; diagnostics for the benchmark report
// (records committed per fsync shows group-commit effectiveness).
func (db *DB) syncs() uint64 { return db.syncCount.Load() }
