package skiplist

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func TestInsertGetOrdering(t *testing.T) {
	s := New()
	keys := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key%05d", i)
		keys = append(keys, k)
		s.Insert([]byte(k), []byte("v"+k))
	}
	for _, k := range keys {
		v, ok := s.Get([]byte(k))
		if !ok || !bytes.Equal(v, []byte("v"+k)) {
			t.Fatalf("get %s = %q, ok=%v", k, v, ok)
		}
	}
	if s.Len() != 1000 {
		t.Fatalf("Len = %d, want 1000", s.Len())
	}
}

func TestOverwrite(t *testing.T) {
	s := New()
	s.Insert([]byte("a"), []byte("1"))
	s.Insert([]byte("a"), []byte("2"))
	v, ok := s.Get([]byte("a"))
	if !ok || !bytes.Equal(v, []byte("2")) {
		t.Fatalf("overwrite failed: %q ok=%v", v, ok)
	}
	if s.Len() != 1 {
		t.Fatalf("Len = %d, want 1", s.Len())
	}
}

func TestTombstone(t *testing.T) {
	s := New()
	s.Insert([]byte("a"), []byte("1"))
	s.Insert([]byte("a"), nil)
	v, ok := s.Get([]byte("a"))
	if !ok || v != nil {
		t.Fatalf("tombstone: v=%q ok=%v", v, ok)
	}
}

func TestMissingKey(t *testing.T) {
	s := New()
	s.Insert([]byte("b"), []byte("1"))
	if _, ok := s.Get([]byte("a")); ok {
		t.Fatal("expected miss for 'a'")
	}
	if _, ok := s.Get([]byte("c")); ok {
		t.Fatal("expected miss for 'c'")
	}
}

func TestAscendSorted(t *testing.T) {
	s := New()
	r := rand.New(rand.NewSource(42))
	keys := r.Perm(500)
	for _, k := range keys {
		s.Insert([]byte(fmt.Sprintf("%04d", k)), []byte("x"))
	}
	prev := ""
	n := 0
	s.Ascend(func(e Entry) bool {
		if string(e.Key) <= prev {
			t.Fatalf("not sorted: %q after %q", e.Key, prev)
		}
		prev = string(e.Key)
		n++
		return true
	})
	if n != 500 {
		t.Fatalf("Ascend yielded %d, want 500", n)
	}
}

func TestAscendEarlyStop(t *testing.T) {
	s := New()
	for i := 0; i < 100; i++ {
		s.Insert([]byte(fmt.Sprintf("%03d", i)), nil)
	}
	n := 0
	s.Ascend(func(e Entry) bool {
		n++
		return n < 10
	})
	if n != 10 {
		t.Fatalf("early stop yielded %d, want 10", n)
	}
}

func TestConcurrentInsertGet(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				k := fmt.Sprintf("w%dk%05d", w, i)
				s.Insert([]byte(k), []byte(k))
				if i%100 == 0 {
					s.Get([]byte(k))
				}
			}
		}(w)
	}
	wg.Wait()
	if s.Len() != 8*2000 {
		t.Fatalf("Len = %d, want %d", s.Len(), 8*2000)
	}
}

func BenchmarkInsert(b *testing.B) {
	s := New()
	buf := make([]byte, 8)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(buf, uint64(i))
		s.Insert(buf, buf)
	}
}

func BenchmarkGetHit(b *testing.B) {
	s := New()
	buf := make([]byte, 8)
	for i := 0; i < 100000; i++ {
		binary.LittleEndian.PutUint64(buf, uint64(i))
		s.Insert(buf, buf)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(buf, uint64(i%100000))
		s.Get(buf)
	}
}
