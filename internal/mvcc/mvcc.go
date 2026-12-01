// Package mvcc implements multi-version concurrency control on top of the
// LSM engine, following the designs in Berenson et al. (1995),
// "A Critique of ANSI SQL Isolation Levels", Cahill et al. ("Serializable
// Snapshot Isolation in PostgreSQL"), and the TiKV/TiDB approach of encoding
// commit timestamps into keys so the KV layer itself stores version chains.
//
// Encoding: every version of user key K is stored as
//
//	escape(K) || 0x00 0x00 || be8(^ts)
//
// where escape replaces each 0x00 byte in K with 0x00 0xFF (so the 0x00 0x00
// terminator cannot occur inside an escaped key) and ^ts is the bitwise NOT
// of the commit timestamp, big-endian. Ascending byte order therefore yields
// versions of one key newest-first, and the versions of K form a contiguous
// range [prefix||0x00…0, prefix||0xFF…F). A snapshot read at ts S is: walk
// that range and take the first version with ts <= S — a delete marker ends
// the walk with "absent".
//
// Isolation: write-write conflicts are detected at commit by comparing
// lastCommitTs[key] against the transaction's start timestamp
// (first-committer-wins, standard snapshot isolation). The Serializable
// level additionally tracks the read set and aborts when any read key was
// concurrently committed — a simplified SSI that prevents write skew and
// lost updates.
package mvcc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/vibe/distributed-sql-db/internal/lsm"
)

// Iso selects a transaction isolation level.
type Iso int

const (
	// ReadCommitted sees the newest committed value at every read.
	ReadCommitted Iso = iota
	// Snapshot reads a fixed snapshot taken at Begin; non-repeatable reads
	// and phantom reads are impossible, write skew is possible.
	Snapshot
	// Serializable = Snapshot + read-set conflict detection (simplified
	// SSI): a concurrent commit touching any key in the read set aborts
	// this transaction at commit.
	Serializable
)

func (i Iso) String() string {
	switch i {
	case ReadCommitted:
		return "read-committed"
	case Snapshot:
		return "snapshot"
	case Serializable:
		return "serializable"
	}
	return "unknown"
}

// ErrConflict is returned by Commit when a concurrent transaction committed
// a conflicting change after this transaction started.
var ErrConflict = errors.New("mvcc: write conflict (concurrent commit)")

// ErrFinished is returned when operating on a committed or rolled-back txn.
var ErrFinished = errors.New("mvcc: transaction already finished")

const (
	flagPut    byte = 1
	flagDelete byte = 2
)

type write struct {
	value   []byte
	deleted bool
}

// DB is a versioned key-value store over the LSM engine.
type DB struct {
	kv *lsm.DB

	mu         sync.Mutex
	ts         uint64
	lastCommit map[string]uint64
	active     map[uint64]int // active snapshot ts -> refcount
}

// Open wraps an LSM database with MVCC versioning, recovering the commit
// clock and per-key last-commit map from the stored version chains.
func Open(opts lsm.Options) (*DB, error) {
	kv, err := lsm.Open(opts)
	if err != nil {
		return nil, err
	}
	db := &DB{kv: kv, lastCommit: map[string]uint64{}, active: map[uint64]int{}}
	if err := db.recover(); err != nil {
		kv.Close()
		return nil, err
	}
	return db, nil
}

// recover rebuilds ts and lastCommit by scanning every versioned key.
func (db *DB) recover() error {
	return db.kv.Scan(nil, nil, func(k, _ []byte) bool {
		if len(k) < 11 {
			return true
		}
		ts := decodeTS(k[len(k)-8:])
		userKey := string(unescape(k[:len(k)-10]))
		if ts > db.ts {
			db.ts = ts
		}
		if ts > db.lastCommit[userKey] {
			db.lastCommit[userKey] = ts
		}
		return true
	})
}

// Close closes the underlying engine.
func (db *DB) Close() error { return db.kv.Close() }

// Dir returns the backing directory of the engine.
func (db *DB) Dir() string { return db.kv.Dir() }

// Begin starts a transaction. For Snapshot and Serializable the snapshot is
// taken immediately; ReadCommitted reads track the newest committed state.
func (db *DB) Begin(iso Iso) *Txn {
	db.mu.Lock()
	defer db.mu.Unlock()
	start := db.ts
	if iso != ReadCommitted {
		db.active[start]++
	}
	return &Txn{db: db, iso: iso, start: start, writes: map[string]write{}, reads: map[string]bool{}}
}

func (db *DB) releaseSnapshot(ts uint64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.active[ts] <= 1 {
		delete(db.active, ts)
		return
	}
	db.active[ts]--
}

// Stats reports the current commit timestamp and active snapshot count.
func (db *DB) Stats() (ts uint64, activeSnapshots int) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.ts, len(db.active)
}

// minActiveTS is the oldest snapshot any running transaction may still read.
func (db *DB) minActiveTS() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	min := db.ts
	for ts := range db.active {
		if ts < min {
			min = ts
		}
	}
	return min
}

// Txn is a transaction; methods are safe from a single goroutine.
type Txn struct {
	db     *DB
	iso    Iso
	start  uint64
	writes map[string]write
	reads  map[string]bool
	fin    bool
}

// Get returns the value for key at the transaction's snapshot. A missing key
// returns found=false. Reads are served from the write buffer first
// (read-your-writes), then from the version chain.
func (t *Txn) Get(key []byte) (value []byte, found bool, err error) {
	if t.fin {
		return nil, false, ErrFinished
	}
	if t.iso == Serializable {
		t.reads[string(key)] = true
	}

	if w, ok := t.writes[string(key)]; ok {
		if w.deleted {
			return nil, false, nil
		}
		return w.value, true, nil
	}

	snap := t.start
	if t.iso == ReadCommitted {
		t.db.mu.Lock()
		snap = t.db.ts
		t.db.mu.Unlock()
	}
	return t.db.versionGet([]byte(key), snap)
}

// Put buffers a write; it becomes visible to others only at Commit.
func (t *Txn) Put(key, value []byte) error {
	if t.fin {
		return ErrFinished
	}
	if value == nil {
		return errors.New("mvcc: nil value (use Delete)")
	}
	t.writes[string(key)] = write{value: append([]byte(nil), value...)}
	return nil
}

// Delete buffers a delete marker.
func (t *Txn) Delete(key []byte) error {
	if t.fin {
		return ErrFinished
	}
	t.writes[string(key)] = write{deleted: true}
	return nil
}

// WriteSet returns the number of buffered writes (observability/tests).
func (t *Txn) WriteSet() int { return len(t.writes) }

func (t *Txn) conflict(k string) bool {
	if ts := t.db.lastCommit[k]; ts > t.start {
		return true
	}
	return false
}

// Commit validates the txn against concurrent commits and publishes its
// writes atomically under the MVCC lock: every key receives the same commit
// timestamp, so readers see either none or all of them.
func (t *Txn) Commit() error {
	if t.fin {
		return ErrFinished
	}
	t.fin = true
	t.db.releaseSnapshot(t.start)

	t.db.mu.Lock()
	defer t.db.mu.Unlock()

	for k := range t.writes {
		if t.conflict(k) {
			t.reads = map[string]bool{}
			return fmt.Errorf("%w: key %q committed after txn start", ErrConflict, k)
		}
	}
	if t.iso == Serializable {
		for k := range t.reads {
			if _, isWrite := t.writes[k]; isWrite {
				continue
			}
			if t.conflict(k) {
				t.reads = map[string]bool{}
				return fmt.Errorf("%w: read key %q changed after txn start", ErrConflict, k)
			}
		}
	}

	t.db.ts++
	commit := t.db.ts
	for k, w := range t.writes {
		var val []byte
		if w.deleted {
			val = []byte{flagDelete}
		} else {
			val = append([]byte{flagPut}, w.value...)
		}
		if err := t.db.kv.Put(versionedKey([]byte(k), commit), val); err != nil {
			return fmt.Errorf("mvcc: commit write failed: %w", err)
		}
		t.db.lastCommit[k] = commit
	}
	t.reads = map[string]bool{}
	t.writes = map[string]write{}
	return nil
}

// Rollback discards the transaction's buffered writes.
func (t *Txn) Rollback() {
	if t.fin {
		return
	}
	t.fin = true
	t.db.releaseSnapshot(t.start)
	t.reads = map[string]bool{}
	t.writes = map[string]write{}
}

// versionGet walks the version chain of key newest-first and returns the
// first version with ts <= snapshot.
func (db *DB) versionGet(key []byte, snapshot uint64) (value []byte, found bool, err error) {
	prefix, lo, hi := versionRange(key)
	var result []byte
	hit := false
	err = db.kv.Scan(lo, hi, func(k, v []byte) bool {
		if len(k) < len(prefix)+8 || string(k[:len(prefix)]) != string(prefix) {
			return false
		}
		if decodeTS(k[len(k)-8:]) > snapshot {
			return true
		}
		if v[0] == flagDelete {
			return false
		}
		result = append([]byte(nil), v[1:]...)
		hit = true
		return false
	})
	if err != nil {
		return nil, false, err
	}
	return result, hit, nil
}

// GC drops versions that no active snapshot can read. For every key it keeps
// the newest version at or below minActiveTS (the one old readers resolve
// to) plus every version above minActiveTS, and deletes the rest.
func (db *DB) GC() (int, error) {
	minActive := db.minActiveTS()
	var drops [][]byte
	var prevKey string
	var keptNewest bool
	err := db.kv.Scan(nil, nil, func(k, _ []byte) bool {
		if len(k) < 9 {
			return true
		}
		userKey := string(k[:len(k)-8])
		if userKey != prevKey {
			prevKey = userKey
			keptNewest = false
		}
		if decodeTS(k[len(k)-8:]) > minActive {
			return true
		}
		if !keptNewest {
			keptNewest = true
			return true
		}
		drops = append(drops, append([]byte(nil), k...))
		return true
	})
	if err != nil {
		return 0, err
	}
	for _, k := range drops {
		if err := db.kv.Delete(k); err != nil {
			return len(drops), err
		}
	}
	return len(drops), nil
}

// versionRange returns the escaped-key prefix and the inclusive/exclusive
// scan bounds covering every version of key.
func versionRange(key []byte) (prefix, lo, hi []byte) {
	prefix = escape(key)
	prefix = append(prefix, 0x00, 0x00)
	lo = append(append([]byte(nil), prefix...), 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00)
	hi = append(append([]byte(nil), prefix...), 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
	return prefix, lo, hi
}

// versionedKey encodes (key, ts) into the sorted version-chain layout.
func versionedKey(key []byte, ts uint64) []byte {
	prefix, _, _ := versionRange(key)
	var suffix [8]byte
	binary.BigEndian.PutUint64(suffix[:], ^ts)
	return append(prefix, suffix[:]...)
}

// decodeTS inverts versionedKey's timestamp encoding.
func decodeTS(b []byte) uint64 {
	return ^binary.BigEndian.Uint64(b)
}

// escape encodes key so that 0x00 0x00 can never appear inside it.
func escape(key []byte) []byte {
	out := make([]byte, 0, len(key)+4)
	for _, b := range key {
		if b == 0x00 {
			out = append(out, 0x00, 0xFF)
			continue
		}
		out = append(out, b)
	}
	return out
}

// unescape inverts escape.
func unescape(key []byte) []byte {
	out := make([]byte, 0, len(key))
	for i := 0; i < len(key); i++ {
		if key[i] == 0x00 && i+1 < len(key) && key[i+1] == 0xFF {
			out = append(out, 0x00)
			i++
			continue
		}
		out = append(out, key[i])
	}
	return out
}

// AutocommitPut writes a committed single-key put at a fresh timestamp.
func (db *DB) AutocommitPut(key, value []byte) error {
	db.mu.Lock()
	db.ts++
	commit := db.ts
	db.mu.Unlock()
	if err := db.kv.Put(versionedKey(key, commit), append([]byte{flagPut}, value...)); err != nil {
		return err
	}
	db.mu.Lock()
	db.lastCommit[string(key)] = commit
	db.mu.Unlock()
	return nil
}

// AutocommitDelete writes a committed single-key delete marker.
func (db *DB) AutocommitDelete(key []byte) error {
	db.mu.Lock()
	db.ts++
	commit := db.ts
	db.mu.Unlock()
	if err := db.kv.Put(versionedKey(key, commit), []byte{flagDelete}); err != nil {
		return err
	}
	db.mu.Lock()
	db.lastCommit[string(key)] = commit
	db.mu.Unlock()
	return nil
}

// ScanLatest yields the newest committed version of every key in [lo, hi),
// skipping deletes and expired/hidden versions. Versioned keys sort by user
// key ascending then newest-version-first, so the first occurrence of a user
// key is its latest version.
func (db *DB) ScanLatest(lo, hi []byte, yield func(key, value []byte) bool) error {
	var prev []byte
	return db.kv.Scan(lo, hi, func(k, v []byte) bool {
		if len(k) < 11 {
			return true
		}
		user := k[:len(k)-10]
		if prev != nil && string(user) == string(prev) {
			return true
		}
		prev = append(prev[:0], user...)
		if v[0] == flagDelete {
			return true
		}
		return yield(unescape(user), v[1:])
	})
}

// GetLatest returns the newest committed value for key outside a txn.
func (db *DB) GetLatest(key []byte) (value []byte, found bool, err error) {
	db.mu.Lock()
	snap := db.ts
	db.mu.Unlock()
	return db.versionGet(key, snap)
}

// EscapeKey exposes the storage key escaping (0x00 -> 0x00 0xFF) for
// callers that compute scan bounds over raw user keys (e.g. SQL indexes).
func EscapeKey(key []byte) []byte { return escape(key) }
