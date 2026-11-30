// Package lsm implements the log-structured merge-tree storage engine
// (O'Neil et al., 1996): WAL → memtable → immutable SSTables with leveled
// compaction. Reads consult the memtable, then every level, using per-table
// bloom filters to skip absent keys and sequence numbers to resolve the
// newest version.
package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/vibe/distributed-sql-db/internal/skiplist"
	"github.com/vibe/distributed-sql-db/internal/sstable"
	"github.com/vibe/distributed-sql-db/internal/wal"
)

// Options configures the engine. Zero fields fall back to defaults.
type Options struct {
	Dir                 string
	Sync                bool  // fsync WAL on every write (durability vs throughput)
	MemTableBytes       int64 // flush memtable above this footprint
	L0CompactionTrigger int   // L0 file count that triggers L0→L1
	BaseLevelBytes      int64 // target size of L1
	LevelMultiplier     int   // target size growth per level
	MaxLevels           int   // total levels (L0..MaxLevels-1)
	MaxOutputBytes      int64 // split compacted output files above this
}

// DefaultOptions returns conservative defaults for a single-node demo engine.
func DefaultOptions(dir string) Options {
	return Options{
		Dir:                 dir,
		Sync:                false,
		MemTableBytes:       1 << 20, // 1 MiB
		L0CompactionTrigger: 4,
		BaseLevelBytes:      4 << 20, // 4 MiB
		LevelMultiplier:     10,
		MaxLevels:           7,
		MaxOutputBytes:      8 << 20, // 8 MiB
	}
}

func (o Options) memTableBytes() int64 {
	if o.MemTableBytes > 0 {
		return o.MemTableBytes
	}
	return 1 << 20
}

func (o Options) l0Trigger() int {
	if o.L0CompactionTrigger > 0 {
		return o.L0CompactionTrigger
	}
	return 4
}

func (o Options) maxLevels() int {
	if o.MaxLevels > 1 {
		return o.MaxLevels
	}
	return 7
}

type tableMeta struct {
	level  int
	num    uint64
	path   string
	minKey []byte
	maxKey []byte
	size   int64
	reader *sstable.Reader
}

// DB is the storage engine. All public methods are safe for concurrent use.
type DB struct {
	opts        Options
	mu          sync.RWMutex
	mem         *skiplist.SkipList
	wlog        *wal.Log
	levels      [][]*tableMeta
	nextNum     uint64
	cp          []int
	compactions CompactionStats
	closed      bool
}

var tableRe = regexp.MustCompile(`^(\d{6})-L(\d+)\.sst$`)

// Open recovers the database from dir: loads existing SSTables into their
// levels, then replays the WAL into a fresh memtable. Sequence numbering
// continues above the highest sequence stored on disk.
func Open(opts Options) (*DB, error) {
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	wlog, _, err := wal.Open(opts.Dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		opts:   opts,
		wlog:   wlog,
		mem:    skiplist.New(),
		levels: make([][]*tableMeta, opts.maxLevels()),
		cp:     make([]int, opts.maxLevels()),
	}
	if err := db.loadTables(); err != nil {
		wlog.Close()
		return nil, err
	}

	maxSeq := uint64(0)
	for _, lvl := range db.levels {
		for _, m := range lvl {
			if s := m.reader.MaxSeq(); s > maxSeq {
				maxSeq = s
			}
		}
	}
	db.mem.SetSeq(maxSeq)

	replayed := 0
	_, err = wlog.Replay(func(r wal.Record) error {
		switch r.Type {
		case wal.TypePut:
			db.mem.Insert(r.Key, r.Value)
		case wal.TypeDelete:
			db.mem.Insert(r.Key, nil)
		default:
			return fmt.Errorf("lsm: unknown WAL record type %d", r.Type)
		}
		replayed++
		return nil
	})
	if err != nil {
		wlog.Close()
		return nil, err
	}
	if db.mem.Size() >= db.opts.memTableBytes() {
		if err := db.Flush(); err != nil {
			wlog.Close()
			return nil, err
		}
	}
	_ = replayed
	return db, nil
}

func (db *DB) loadTables() error {
	entries, err := os.ReadDir(db.opts.Dir)
	if err != nil {
		return err
	}
	for _, de := range entries {
		name := de.Name()
		if strings.HasSuffix(name, ".tmp") {
			os.Remove(filepath.Join(db.opts.Dir, name))
			continue
		}
		m := tableRe.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		var num uint64
		var level int
		fmt.Sscanf(m[1], "%06d", &num)
		fmt.Sscanf(m[2], "%d", &level)
		if level >= db.opts.maxLevels() {
			continue
		}
		path := filepath.Join(db.opts.Dir, name)
		r, err := sstable.OpenFile(path)
		if err != nil {
			return fmt.Errorf("lsm: table %s: %w", name, err)
		}
		fi, err := de.Info()
		if err != nil {
			return err
		}
		meta := &tableMeta{
			level:  level,
			num:    num,
			path:   path,
			minKey: r.MinKey(),
			maxKey: r.MaxKey(),
			size:   fi.Size(),
			reader: r,
		}
		db.levels[level] = append(db.levels[level], meta)
		if num >= db.nextNum {
			db.nextNum = num + 1
		}
	}
	sort.Slice(db.levels[0], func(i, j int) bool { return db.levels[0][i].num > db.levels[0][j].num })
	for l := 1; l < len(db.levels); l++ {
		sort.Slice(db.levels[l], func(i, j int) bool {
			return string(db.levels[l][i].minKey) < string(db.levels[l][j].minKey)
		})
	}
	return nil
}

// Put stores key → value durably (WAL first, then memtable).
func (db *DB) Put(key, value []byte) error {
	return db.write(wal.TypePut, key, value)
}

// Delete writes a tombstone for key.
func (db *DB) Delete(key []byte) error {
	return db.write(wal.TypeDelete, key, nil)
}

func (db *DB) write(t wal.Type, key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return os.ErrClosed
	}
	if err := db.wlog.Append(t, key, value, db.opts.Sync); err != nil {
		return err
	}
	db.mem.Insert(key, value)
	if db.mem.Size() >= db.opts.memTableBytes() {
		return db.flushLocked()
	}
	return nil
}

// Flush writes the current memtable to an L0 SSTable and rotates the WAL.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return os.ErrClosed
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if err := db.rotateWALLocked(); err != nil {
		return err
	}
	if db.mem.Len() == 0 {
		return nil
	}
	num := db.nextNum
	db.nextNum++
	w := &sstable.Writer{}
	var maxSeq uint64
	var err error
	db.mem.Ascend(func(e skiplist.Entry) bool {
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
		if err = w.Add(sstable.Entry{Key: e.Key, Value: e.Value, Seq: e.Seq}); err != nil {
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	w.MaxSeq = maxSeq
	raw, err := w.Build()
	if err != nil {
		return err
	}
	meta, err := db.writeTable(num, 0, raw)
	if err != nil {
		return err
	}
	db.levels[0] = append([]*tableMeta{meta}, db.levels[0]...)
	newMem := skiplist.New()
	newMem.SetSeq(db.mem.Seq()) // keep the global sequence monotonic across flushes
	db.mem = newMem
	return db.maybeCompactLocked()
}

func (db *DB) rotateWALLocked() error {
	return db.wlog.Rotate()
}

// writeTable durably persists raw table bytes and returns its metadata.
func (db *DB) writeTable(num uint64, level int, raw []byte) (*tableMeta, error) {
	path := filepath.Join(db.opts.Dir, fmt.Sprintf("%06d-L%d.sst", num, level))
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	if d, err := os.Open(db.opts.Dir); err == nil {
		d.Sync()
		d.Close()
	}
	r, err := sstable.Open(raw)
	if err != nil {
		return nil, err
	}
	return &tableMeta{
		level:  level,
		num:    num,
		path:   path,
		minKey: append([]byte(nil), r.MinKey()...),
		maxKey: append([]byte(nil), r.MaxKey()...),
		size:   int64(len(raw)),
		reader: r,
	}, nil
}

// Get returns the newest value for key; found is false for absent keys and
// tombstones.
func (db *DB) Get(key []byte) (value []byte, found bool, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, false, os.ErrClosed
	}
	if v, ok := db.mem.Get(key); ok {
		if v == nil {
			return nil, false, nil
		}
		return v, true, nil
	}
	var best *sstable.Entry
	for lvl := 0; lvl < len(db.levels); lvl++ {
		for _, m := range db.levels[lvl] {
			if less(key, m.minKey) || less(m.maxKey, key) {
				continue
			}
			if !m.reader.MayContain(key) {
				continue
			}
			e, err := m.reader.Get(key)
			if err != nil {
				return nil, false, err
			}
			if e != nil && (best == nil || e.Seq > best.Seq) {
				best = e
			}
		}
	}
	if best == nil || best.Value == nil {
		return nil, false, nil
	}
	return best.Value, true, nil
}

func less(a, b []byte) bool { return string(a) < string(b) }

// Close syncs the WAL. Committed data survives via WAL replay on the next
// open; the memtable is not force-flushed.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	return db.wlog.Close()
}

// LevelStat summarizes one level of the LSM tree.
type LevelStat struct {
	Files int
	Bytes int64
}

// Stats returns a point-in-time snapshot of engine internals.
func (db *DB) Stats() (memBytes int64, memEntries int, levels []LevelStat, comp CompactionStats) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	memBytes = db.mem.Size()
	memEntries = db.mem.Len()
	levels = make([]LevelStat, len(db.levels))
	for l := range db.levels {
		levels[l].Files = len(db.levels[l])
		for _, m := range db.levels[l] {
			levels[l].Bytes += m.size
		}
	}
	comp = db.compactions
	return
}
