// Package skiplist implements the ordered in-memory structure backing the
// LSM memtable, after the design in Pugh, "Skip Lists: A Probabilistic
// Alternative to Balanced Trees" (1990).
package skiplist

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
)

const (
	maxLevel    = 16
	branchingP  = 4 // level promotion probability = 1/branchingP
	maxEntryLen = 1 << 30
)

// entry is an internal node payload. value == nil marks a tombstone.
type entry struct {
	key   []byte
	value []byte
	seq   uint64
}

// SkipList is a concurrency-safe ordered map from []byte keys to values.
// A zero value is not usable; construct with New.
type SkipList struct {
	mu    sync.RWMutex
	head  []*node
	size  int64 // approximate bytes of keys + values
	rng   *rand.Rand
	seq   atomic.Uint64
	level int
}

type node struct {
	e    *entry
	next []*node
}

// New returns an empty skiplist.
func New() *SkipList {
	return &SkipList{
		head: make([]*node, maxLevel),
		rng:  rand.New(rand.NewSource(0x5eed)),
	}
}

func (s *SkipList) randomLevel() int {
	lvl := 1
	for lvl < maxLevel && s.rng.Intn(branchingP) == 0 {
		lvl++
	}
	return lvl
}

// SetSeq seeds the monotonic sequence counter (used on WAL replay).
func (s *SkipList) SetSeq(v uint64) { s.seq.Store(v) }

// Seq returns the current sequence number.
func (s *SkipList) Seq() uint64 { return s.seq.Load() }

// Insert stores key → value with tombstone semantics when value == nil.
// Returns the assigned sequence number.
func (s *SkipList) Insert(key, value []byte) uint64 {
	seq := s.seq.Add(1)
	e := &entry{key: append([]byte(nil), key...), value: value, seq: seq}
	if value != nil {
		e.value = append([]byte(nil), value...)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	update := make([]*node, maxLevel)
	cur := (*node)(nil)
	for lvl := s.level - 1; lvl >= 0; lvl-- {
		var next *node
		if cur == nil {
			next = s.head[lvl]
		} else {
			next = cur.next[lvl]
		}
		for next != nil && bytes.Compare(next.e.key, key) < 0 {
			cur = next
			next = next.next[lvl]
		}
		update[lvl] = cur
	}

	// Overwrite in place: update the existing node's value and sequence.
	var cand *node
	if len(update) > 0 {
		var prev *node
		if update[0] == nil {
			prev = nil
		} else {
			prev = update[0]
		}
		if prev == nil {
			cand = s.head[0]
		} else {
			cand = prev.next[0]
		}
	}
	if cand != nil && bytes.Equal(cand.e.key, key) {
		oldLen := len(cand.e.value)
		if value == nil {
			cand.e.value = nil
		} else {
			cand.e.value = append([]byte(nil), value...)
		}
		s.size += int64(len(cand.e.value) - oldLen)
		cand.e.seq = seq
		return seq
	}

	lvl := s.randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = nil
		}
		s.level = lvl
	}

	// update[i] == nil means the new node splices in directly after the
	// sentinel head at that level.
	n := &node{e: e, next: make([]*node, lvl)}
	var prev *node
	for i := 0; i < lvl; i++ {
		if update[i] == nil {
			prev = nil
		} else {
			prev = update[i]
		}
		if prev == nil {
			n.next[i] = s.head[i]
			s.head[i] = n
		} else {
			n.next[i] = prev.next[i]
			prev.next[i] = n
		}
	}

	s.size += int64(len(key) + len(e.value) + 32)
	return seq
}

// Get returns the value for key, and whether the key exists. A present key
// with ok == true and a nil result is a tombstone.
func (s *SkipList) Get(key []byte) (value []byte, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var cur *node
	for lvl := s.level - 1; lvl >= 0; lvl-- {
		var next *node
		if cur == nil {
			next = s.head[lvl]
		} else {
			next = cur.next[lvl]
		}
		for next != nil && bytes.Compare(next.e.key, key) < 0 {
			cur = next
			next = next.next[lvl]
		}
	}
	var cand *node
	if cur == nil {
		cand = s.head[0]
	} else {
		cand = cur.next[0]
	}
	if cand != nil && bytes.Equal(cand.e.key, key) {
		return cand.e.value, true
	}
	return nil, false
}

// Len returns the number of live entries including tombstones.
func (s *SkipList) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for cur := s.head[0]; cur != nil; cur = cur.next[0] {
		n++
	}
	return n
}

// Size approximates memory footprint in bytes.
func (s *SkipList) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// Entry is a public read-only snapshot of one record.
type Entry struct {
	Key   []byte
	Value []byte // nil for tombstones
	Seq   uint64
}

// Ascend yields every entry in key order until yield returns false.
func (s *SkipList) Ascend(yield func(Entry) bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for cur := s.head[0]; cur != nil; cur = cur.next[0] {
		if !yield(Entry{Key: cur.e.key, Value: cur.e.value, Seq: cur.e.seq}) {
			return
		}
	}
}

// AscendGreaterOrEqual yields entries with key >= pivot in key order until
// yield returns false. A nil pivot starts from the smallest key.
func (s *SkipList) AscendGreaterOrEqual(pivot []byte, yield func(Entry) bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var cur *node
	if pivot != nil {
		for lvl := s.level - 1; lvl >= 0; lvl-- {
			next := s.head[lvl]
			if cur != nil {
				next = cur.next[lvl]
			}
			for next != nil && bytes.Compare(next.e.key, pivot) < 0 {
				cur = next
				next = next.next[lvl]
			}
		}
	}
	var start *node
	if cur == nil {
		start = s.head[0]
	} else {
		start = cur.next[0]
	}
	for cur := start; cur != nil; cur = cur.next[0] {
		if !yield(Entry{Key: cur.e.key, Value: cur.e.value, Seq: cur.e.seq}) {
			return
		}
	}
}
