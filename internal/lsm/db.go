// Package lsm implements the log-structured merge-tree storage engine
// (O'Neil et al., 1996): WAL → memtable → immutable SSTables with background
// leveled compaction, following the LevelDB architecture: immutable version
// snapshots give lock-free reads, a background goroutine performs
// compactions, and WAL fsyncs are batched via group commit.
package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vibe/distributed-sql-db/internal/skiplist"
	"github.com/vibe/distributed-sql-db/internal/sstable"
	"github.com/vibe/distributed-sql-db/internal/wal"
)

// Options configures the engine. Zero fields fall back to defaults.
type Options struct {
	Dir string
	// Sync, when true, makes every acknowledged write durable before Put
	// returns, using group commit: concurrent writers share one fsync.
	Sync                bool
	MemTableBytes       int64
	L0CompactionTrigger int
	BaseLevelBytes      int64
	LevelMultiplier     int
	MaxLevels           int
	MaxOutputBytes      int64
	// Compression enables per-block flate compression of SSTable data
	// blocks. Off by default: on incompressible (random) values the CPU
	// cost outweighs the space savings; enable for compressible payloads.
	Compression bool
}

// DefaultOptions returns conservative defaults for a single-node demo engine.
func DefaultOptions(dir string) Options {
	return Options{
		Dir:                 dir,
		Sync:                false,
		MemTableBytes:       1 << 20,
		L0CompactionTrigger: 4,
		BaseLevelBytes:      4 << 20,
		LevelMultiplier:     10,
		MaxLevels:           7,
		MaxOutputBytes:      8 << 20,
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

// version is an immutable snapshot of the LSM tree: one slice of table
// metadata per level. Readers load it atomically; writers publish new
// versions via copy-on-edit under verMu.
type version struct {
	levels [][]*tableMeta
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
	opts    Options
	version atomic.Pointer[version]
	verMu   sync.Mutex // serializes version publishes

	mu  sync.RWMutex // serializes WAL append + memtable mutation
	mem *skiplist.SkipList
	log *wal.Log

	writeQ    chan *writeReq
	syncCount atomic.Uint64

	compactMu sync.Mutex // one compaction at a time
	cp        []int      // per-level compaction pointers (compactMu only)

	numMu   sync.Mutex // guards nextNum
	nextNum uint64

	kick        chan struct{}
	condMu      sync.Mutex
	compactCond *sync.Cond

	statsMu      sync.Mutex
	compactions  CompactionStats
	compactionEr error

	closed atomic.Bool
	done   chan struct{}
	wg     sync.WaitGroup
}

var tableRe = regexp.MustCompile(`^(\d{6})-L(\d+)\.sst$`)

// Open recovers the database from dir: loads existing SSTables into their
// levels, replays the WAL into a fresh memtable, and starts the background
// compactor. Sequence numbering continues above the highest stored sequence.
func Open(opts Options) (*DB, error) {
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	log, _, err := wal.Open(opts.Dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		opts: opts,
		log:  log,
		mem:  skiplist.New(),
		cp:   make([]int, opts.maxLevels()),
		kick: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	db.compactCond = sync.NewCond(&db.condMu)
	db.writeQ = make(chan *writeReq, 1024)

	ver := &version{levels: make([][]*tableMeta, opts.maxLevels())}
	maxSeq := uint64(0)
	if err := db.loadTables(ver, &maxSeq); err != nil {
		log.Close()
		return nil, err
	}
	db.version.Store(ver)
	db.mem.SetSeq(maxSeq)

	replay := func(r wal.Record) error {
		switch r.Type {
		case wal.TypePut:
			db.mem.Insert(r.Key, r.Value)
		case wal.TypeDelete:
			db.mem.Insert(r.Key, nil)
		default:
			return fmt.Errorf("lsm: unknown WAL record type %d", r.Type)
		}
		return nil
	}
	if _, err := wal.ReplayFlushed(opts.Dir, replay); err != nil {
		log.Close()
		return nil, err
	}
	if _, err := log.Replay(replay); err != nil {
		log.Close()
		return nil, err
	}

	db.wg.Add(2)
	go db.writerLoop()
	go db.compactorLoop()
	db.signalCompactor()
	return db, nil
}

func (db *DB) loadTables(ver *version, maxSeq *uint64) error {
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
		ver.levels[level] = append(ver.levels[level], meta)
		if s := r.MaxSeq(); s > *maxSeq {
			*maxSeq = s
		}
		if num >= db.nextNum {
			db.nextNum = num + 1
		}
	}
	sort.Slice(ver.levels[0], func(i, j int) bool { return ver.levels[0][i].num > ver.levels[0][j].num })
	for l := 1; l < len(ver.levels); l++ {
		sortByMinKey(ver.levels[l])
	}
	return nil
}

// throttle blocks writes while L0 is far above its compaction trigger,
// giving the background compactor a chance to drain the level (backpressure).
func (db *DB) throttle() {
	trigger := 2 * db.opts.l0Trigger()
	for {
		if db.closed.Load() {
			return
		}
		if v := db.version.Load(); len(v.levels[0]) < trigger {
			return
		}
		db.condMu.Lock()
		db.compactCond.Wait()
		db.condMu.Unlock()
	}
}

func (db *DB) flushLocked() error {
	if db.mem.Len() == 0 {
		return nil
	}
	if _, err := db.log.Rotate(); err != nil {
		return err
	}
	num := db.allocNum()
	w := &sstable.Writer{Compression: db.opts.Compression}
	var maxSeq uint64
	var buildErr error
	db.mem.Ascend(func(e skiplist.Entry) bool {
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
		if buildErr = w.Add(sstable.Entry{Key: e.Key, Value: e.Value, Seq: e.Seq}); buildErr != nil {
			return false
		}
		return true
	})
	if buildErr != nil {
		return buildErr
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
	db.publish(func(v *version) *version {
		nv := v.clone()
		nv.levels[0] = append([]*tableMeta{meta}, v.levels[0]...)
		return nv
	})
	newMem := skiplist.New()
	newMem.SetSeq(db.mem.Seq())
	db.mem = newMem
	// The flushed WAL segments are only now safe to delete: every record
	// they covered is durably in the SSTable published above (the flushed
	// memtable just became this SSTable). Deleting earlier leaves a crash
	// window where synced writes are lost.
	db.removeFlushedSegments()
	db.signalCompactor()
	return nil
}

// removeFlushedSegments deletes every retained WAL segment in dir. Safe only
// once the memtable covering them has been durably written to an SSTable:
// the flushed memtable just became that SSTable, so the segments carry no
// unrecoverable data.
func (db *DB) removeFlushedSegments() {
	matches, _ := filepath.Glob(filepath.Join(db.opts.Dir, "wal.log.*.flushed"))
	for _, p := range matches {
		os.Remove(p)
	}
}

func (db *DB) allocNum() uint64 {
	db.numMu.Lock()
	defer db.numMu.Unlock()
	n := db.nextNum
	db.nextNum++
	return n
}

// publish applies a copy-on-edit version transition atomically; edit runs
// under verMu and must derive the next version purely from its argument.
func (db *DB) publish(edit func(*version) *version) {
	db.verMu.Lock()
	defer db.verMu.Unlock()
	for {
		cur := db.version.Load()
		if db.version.CompareAndSwap(cur, edit(cur)) {
			return
		}
	}
}

func (v *version) clone() *version {
	nv := &version{levels: make([][]*tableMeta, len(v.levels))}
	for l := range v.levels {
		nv.levels[l] = append(nv.levels[l], v.levels[l]...)
	}
	return nv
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

// Dir returns the backing directory.
func (db *DB) Dir() string { return db.opts.Dir }

// Get returns the newest value for key; found is false for absent keys and
// tombstones. Reads never block on writes or compaction: the memtable is
// sampled under a short read lock, then an immutable version snapshot is
// scanned lock-free.
func (db *DB) Get(key []byte) (value []byte, found bool, err error) {
	if db.closed.Load() {
		return nil, false, os.ErrClosed
	}
	db.mu.RLock()
	v, ok := db.mem.Get(key)
	db.mu.RUnlock()
	if ok {
		if v == nil {
			return nil, false, nil
		}
		return v, true, nil
	}
	ver := db.version.Load()
	var best *sstable.Entry
	for lvl := range ver.levels {
		for _, m := range ver.levels[lvl] {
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

func (db *DB) signalCompactor() {
	select {
	case db.kick <- struct{}{}:
	default:
	}
}

// compactorLoop drains compactions whenever signalled, until shutdown.
func (db *DB) compactorLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.done:
			return
		case <-db.kick:
		}
		for {
			if db.closed.Load() {
				return
			}
			more, err := db.compactOnce()
			if err != nil {
				db.statsMu.Lock()
				if db.compactionEr == nil {
					db.compactionEr = err
				}
				db.statsMu.Unlock()
				break
			}
			if !more {
				break
			}
		}
		db.condMu.Lock()
		db.compactCond.Broadcast()
		db.condMu.Unlock()
	}
}

// CompactionError returns the first background compaction failure, if any.
func (db *DB) CompactionError() error {
	db.statsMu.Lock()
	defer db.statsMu.Unlock()
	return db.compactionEr
}

// Close stops the compactor and syncs the WAL. Committed data survives via
// WAL replay on the next open; the memtable is not force-flushed.
func (db *DB) Close() error {
	if db.closed.Swap(true) {
		return nil
	}
	close(db.done)
	db.condMu.Lock()
	db.compactCond.Broadcast()
	db.condMu.Unlock()
	db.wg.Wait()
	return db.log.Close()
}

// LevelStat summarizes one level of the LSM tree.
type LevelStat struct {
	Files int
	Bytes int64
}

// Stats returns a point-in-time snapshot of engine internals.
func (db *DB) Stats() (memBytes int64, memEntries int, levels []LevelStat, comp CompactionStats) {
	db.mu.RLock()
	memBytes = db.mem.Size()
	memEntries = db.mem.Len()
	db.mu.RUnlock()

	ver := db.version.Load()
	levels = make([]LevelStat, len(ver.levels))
	for l := range ver.levels {
		levels[l].Files = len(ver.levels[l])
		for _, m := range ver.levels[l] {
			levels[l].Bytes += m.size
		}
	}
	db.statsMu.Lock()
	comp = db.compactions
	db.statsMu.Unlock()
	return
}

// waitForCompactions polls until the background compactor has performed at
// least one compaction or the deadline expires. Test helper.
func (db *DB) waitForCompactions(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, _, _, c := db.Stats(); c.Invocations > 0 {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return false
}
