package lsm

import (
	"container/heap"
	"os"
	"sort"
	"time"

	"github.com/vibe/distributed-sql-db/internal/sstable"
)

// CompactionStats accumulates background work counters for observability.
type CompactionStats struct {
	Invocations   uint64
	BytesRead     uint64
	BytesWritten  uint64
	FilesDropped  uint64
	FilesCreated  uint64
	TotalDuration time.Duration
}

// entryIter walks entries in (key asc, seq desc) order.
type entryIter interface {
	Next() bool
	Cur() sstable.Entry
	Err() error
}

// fileIter lazily decodes blocks of one SSTable in stored order.
type fileIter struct {
	r    *sstable.Reader
	bi   int
	cur  []*sstable.Entry
	ci   int
	err  error
	done bool
}

func newFileIter(r *sstable.Reader) *fileIter {
	return &fileIter{r: r}
}

func (it *fileIter) loadBlock() bool {
	for {
		if it.bi >= it.r.NumBlocks() {
			return false
		}
		it.cur = it.r.Block(it.bi)
		it.bi++
		it.ci = 0
		if len(it.cur) > 0 {
			return true
		}
	}
}

func (it *fileIter) Next() bool {
	if it.err != nil || it.done {
		return false
	}
	if it.cur == nil || it.ci >= len(it.cur) {
		if !it.loadBlock() {
			it.done = true
			return false
		}
	}
	it.ci++
	return true
}

func (it *fileIter) Cur() sstable.Entry { return *it.cur[it.ci-1] }

func (it *fileIter) Err() error { return it.err }

type mergeItem struct {
	it entryIter
	e  sstable.Entry
}

type mergeHeap []mergeItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	a, b := h[i].e, h[j].e
	if c := keyCmp(a.Key, b.Key); c != 0 {
		return c < 0
	}
	return a.Seq > b.Seq
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(mergeItem)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

func keyCmp(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

// mergeIter streams a k-way merge over entryIters, newest-seq-first per key.
type mergeIter struct {
	h       *mergeHeap
	err     error
	started bool
}

func newMergeIter(iters []entryIter) *mergeIter {
	h := &mergeHeap{}
	for _, it := range iters {
		if it.Next() {
			*h = append(*h, mergeItem{it: it, e: it.Cur()})
		} else if err := it.Err(); err != nil {
			return &mergeIter{h: h, err: err}
		}
	}
	heap.Init(h)
	return &mergeIter{h: h}
}

func (m *mergeIter) Next() bool {
	if m.err != nil {
		return false
	}
	if !m.started {
		m.started = true
		return len(*m.h) > 0
	}
	if len(*m.h) == 0 {
		return false
	}
	top := (*m.h)[0]
	if top.it.Next() {
		(*m.h)[0].e = top.it.Cur()
		heap.Fix(m.h, 0)
	} else {
		if m.err = top.it.Err(); m.err != nil {
			return false
		}
		heap.Pop(m.h)
	}
	return len(*m.h) > 0
}

func (m *mergeIter) Cur() sstable.Entry { return (*m.h)[0].e }

// pickCompactionLevel returns, for snapshot v, the level with the worst
// score >= 1, or -1 when no compaction is due.
func pickCompactionLevel(v *version, opts Options) int {
	best, bestScore := -1, 1.0
	l0Score := float64(len(v.levels[0])) / float64(opts.l0Trigger())
	if l0Score >= bestScore {
		best, bestScore = 0, l0Score
	}
	for l := 1; l < opts.maxLevels()-1; l++ {
		size := int64(0)
		for _, m := range v.levels[l] {
			size += m.size
		}
		score := float64(size) / float64(levelTarget(opts, l))
		if score >= bestScore {
			best, bestScore = l, score
		}
	}
	return best
}

func levelTarget(opts Options, level int) int64 {
	if level <= 1 {
		return opts.BaseLevelBytes
	}
	t := opts.BaseLevelBytes
	for i := 1; i < level; i++ {
		t *= int64(opts.LevelMultiplier)
	}
	return t
}

// compactOnce performs at most one compaction against the current version
// snapshot and publishes the result. All file I/O happens lock-free; only
// the final version edit takes verMu. Returns whether more compaction work
// may be pending.
func (db *DB) compactOnce() (bool, error) {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	v := db.version.Load()
	level := pickCompactionLevel(v, db.opts)
	if level < 0 {
		return false, nil
	}

	next := level + 1
	var inputs []*tableMeta
	if level == 0 {
		inputs = append(inputs, v.levels[0]...)
	} else {
		i := db.cp[level] % len(v.levels[level])
		inputs = append(inputs, v.levels[level][i])
		db.cp[level]++
	}
	lo, hi := inputs[0].minKey, inputs[0].maxKey
	for _, m := range inputs[1:] {
		if keyCmp(m.minKey, lo) < 0 {
			lo = m.minKey
		}
		if keyCmp(m.maxKey, hi) > 0 {
			hi = m.maxKey
		}
	}
	var overlaps []*tableMeta
	for _, m := range v.levels[next] {
		if keyCmp(m.maxKey, lo) >= 0 && keyCmp(m.minKey, hi) <= 0 {
			overlaps = append(overlaps, m)
		}
	}

	var iters []entryIter
	readBytes := uint64(0)
	for _, m := range append(append([]*tableMeta{}, inputs...), overlaps...) {
		iters = append(iters, newFileIter(m.reader))
		readBytes += uint64(m.size)
	}
	m := newMergeIter(iters)

	start := time.Now()
	var outs []*tableMeta
	var w *sstable.Writer
	var outMaxSeq uint64
	outSize := 0
	var lastKey []byte
	flushOut := func() error {
		if w == nil {
			return nil
		}
		w.Compression = true
		w.MaxSeq = outMaxSeq
		raw, err := w.Build()
		if err != nil {
			return err
		}
		meta, err := db.writeTable(db.allocNum(), next, raw)
		if err != nil {
			return err
		}
		outs = append(outs, meta)
		outSize = 0
		w = nil
		return nil
	}

	for m.Next() {
		e := m.Cur()
		if lastKey != nil && keyCmp(e.Key, lastKey) == 0 {
			continue // shadowed older version
		}
		lastKey = append(lastKey[:0], e.Key...)
		if e.Value == nil && next == db.opts.maxLevels()-1 {
			continue // tombstone reaches the bottom: data fully expired
		}
		if w != nil && int64(outSize) >= db.opts.MaxOutputBytes {
			if err := flushOut(); err != nil {
				return true, err
			}
		}
		if w == nil {
			w = &sstable.Writer{}
		}
		if err := w.Add(e); err != nil {
			return true, err
		}
		if e.Seq > outMaxSeq {
			outMaxSeq = e.Seq
		}
		outSize += len(e.Key) + len(e.Value) + 16
	}
	if m.err != nil {
		return true, m.err
	}
	if err := flushOut(); err != nil {
		return true, err
	}

	inLevel := level
	inNext := next
	dropped := len(inputs) + len(overlaps)
	db.publish(func(cv *version) *version {
		nv := cv.clone()
		nv.levels[inLevel] = removeAll(nv.levels[inLevel], inputs)
		nv.levels[inNext] = removeAll(nv.levels[inNext], overlaps)
		nv.levels[inNext] = append(nv.levels[inNext], outs...)
		sortByMinKey(nv.levels[inNext])
		db.statsMu.Lock()
		db.compactions.Invocations++
		db.compactions.BytesRead += readBytes
		for _, o := range outs {
			db.compactions.BytesWritten += uint64(o.size)
			db.compactions.FilesCreated++
		}
		db.compactions.FilesDropped += uint64(dropped)
		db.compactions.TotalDuration += time.Since(start)
		db.statsMu.Unlock()
		return nv
	})

	for _, m := range inputs {
		os.Remove(m.path)
	}
	for _, m := range overlaps {
		os.Remove(m.path)
	}
	return true, nil
}

// removeAll filters metas by identity, preserving order.
func removeAll(metas, drop []*tableMeta) []*tableMeta {
	gone := make(map[*tableMeta]bool, len(drop))
	for _, m := range drop {
		gone[m] = true
	}
	out := metas[:0]
	for _, m := range metas {
		if !gone[m] {
			out = append(out, m)
		}
	}
	return out
}

func sortByMinKey(metas []*tableMeta) {
	sort.Slice(metas, func(i, j int) bool {
		return keyCmp(metas[i].minKey, metas[j].minKey) < 0
	})
}
