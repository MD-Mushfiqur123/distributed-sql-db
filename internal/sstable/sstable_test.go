package sstable

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

func buildTestTable(t *testing.T, n int) ([]byte, []Entry) {
	t.Helper()
	w := &Writer{}
	var entries []Entry
	for i := 0; i < n; i++ {
		e := Entry{Key: []byte(fmt.Sprintf("key%06d", i)), Value: []byte(fmt.Sprintf("value-%06d", i)), Seq: uint64(i + 1)}
		if err := w.Add(e); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, e)
	}
	raw, err := w.Build()
	if err != nil {
		t.Fatal(err)
	}
	return raw, entries
}

func TestRoundTripGet(t *testing.T) {
	raw, entries := buildTestTable(t, 5000)
	r, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Count() != 5000 {
		t.Fatalf("count = %d", r.Count())
	}
	for _, e := range entries {
		got, err := r.Get(e.Key)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || !bytes.Equal(got.Value, e.Value) {
			t.Fatalf("get %q failed: %+v", e.Key, got)
		}
	}
	if _, err := r.Get([]byte("absent")); err != nil {
		t.Fatal(err)
	}
}

func TestManyBlocks(t *testing.T) {
	raw, entries := buildTestTable(t, 20000)
	r, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.index) < 5 {
		t.Fatalf("expected multiple blocks, got %d", len(r.index))
	}
	if !bytes.Equal(r.MinKey(), []byte("key000000")) || !bytes.Equal(r.MaxKey(), []byte("key019999")) {
		t.Fatalf("range = %q..%q", r.MinKey(), r.MaxKey())
	}
	for _, i := range []int{0, 1, 9999, 19999} {
		got, err := r.Get(entries[i].Key)
		if err != nil || got == nil || !bytes.Equal(got.Value, entries[i].Value) {
			t.Fatalf("get entry %d failed", i)
		}
	}
}

func TestTombstoneRoundTrip(t *testing.T) {
	w := &Writer{}
	w.Add(Entry{Key: []byte("a"), Value: nil, Seq: 1})
	w.Add(Entry{Key: []byte("b"), Value: []byte("vb"), Seq: 2})
	raw, err := w.Build()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := r.Get([]byte("a"))
	if a == nil || a.Value != nil {
		t.Fatalf("tombstone lost: %+v", a)
	}
	b, _ := r.Get([]byte("b"))
	if b == nil || !bytes.Equal(b.Value, []byte("vb")) {
		t.Fatalf("b lost: %+v", b)
	}
}

func TestDuplicateKeysNewestSeqWins(t *testing.T) {
	w := &Writer{}
	w.Add(Entry{Key: []byte("k"), Value: []byte("old"), Seq: 1})
	w.Add(Entry{Key: []byte("k"), Value: []byte("new"), Seq: 2})
	raw, _ := w.Build()
	r, _ := Open(raw)
	got, _ := r.Get([]byte("k"))
	if !bytes.Equal(got.Value, []byte("new")) {
		t.Fatalf("got %q, want newest", got.Value)
	}
}

func TestCorruptionDetected(t *testing.T) {
	raw, _ := buildTestTable(t, 100)
	raw[10] ^= 0xff
	if _, err := Open(raw); err == nil {
		t.Fatal("expected checksum error on corrupted data")
	}
}

func TestBadMagic(t *testing.T) {
	raw, _ := buildTestTable(t, 10)
	raw[len(raw)-1] ^= 0xff // flip a CRC byte won't help; corrupt magic instead
	raw2 := append([]byte(nil), raw...)
	copy(raw2[len(raw2)-48:], []byte("XXXXXXXX"))
	if _, err := Open(raw2); err == nil {
		t.Fatal("expected magic error")
	}
}

func TestOutOfOrderRejected(t *testing.T) {
	w := &Writer{}
	w.Add(Entry{Key: []byte("b"), Value: []byte("1"), Seq: 1})
	if err := w.Add(Entry{Key: []byte("a"), Value: []byte("2"), Seq: 2}); err == nil {
		t.Fatal("expected out-of-order error")
	}
}

func TestEmptyRejected(t *testing.T) {
	w := &Writer{}
	if _, err := w.Build(); err == nil {
		t.Fatal("expected empty-table error")
	}
}

func TestIterateAll(t *testing.T) {
	raw, entries := buildTestTable(t, 3000)
	r, _ := Open(raw)
	i := 0
	r.Iterate(func(e Entry) bool {
		if !bytes.Equal(e.Key, entries[i].Key) {
			t.Fatalf("iter %d: %q != %q", i, e.Key, entries[i].Key)
		}
		i++
		return true
	})
	if i != len(entries) {
		t.Fatalf("iterated %d, want %d", i, len(entries))
	}
}

func BenchmarkSSTableWrite(b *testing.B) {
	w := &Writer{}
	val := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Add(Entry{Key: []byte(fmt.Sprintf("key%09d", i)), Value: val, Seq: uint64(i)})
	}
	b.StopTimer()
	w.Build()
}

func BenchmarkSSTableGet(b *testing.B) {
	w := &Writer{}
	val := make([]byte, 100)
	n := 100000
	for i := 0; i < n; i++ {
		w.Add(Entry{Key: []byte(fmt.Sprintf("key%09d", i)), Value: val, Seq: uint64(i)})
	}
	raw, _ := w.Build()
	r, _ := Open(raw)
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get([]byte(fmt.Sprintf("key%09d", rnd.Intn(n))))
	}
}

func TestCompressionRoundTrip(t *testing.T) {
	w := &Writer{Compression: true}
	value := bytes.Repeat([]byte("compressible-payload-"), 400)
	for i := 0; i < 500; i++ {
		if err := w.Add(Entry{Key: []byte(fmt.Sprintf("key%05d", i)), Value: value, Seq: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := w.Build()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.Count() != 500 {
		t.Fatalf("count = %d", r.Count())
	}
	for i := 0; i < 500; i++ {
		e, err := r.Get([]byte(fmt.Sprintf("key%05d", i)))
		if err != nil || e == nil {
			t.Fatalf("get key%05d: e=%v err=%v", i, e, err)
		}
		if !bytes.Equal(e.Value, value) {
			t.Fatalf("value mismatch for key%05d", i)
		}
	}
	var seen int
	err = r.IterateRange([]byte("key00100"), []byte("key00110"), func(e Entry) bool {
		seen++
		return true
	})
	if err != nil || seen != 10 {
		t.Fatalf("IterateRange saw %d entries err=%v", seen, err)
	}
}

func TestCompressionSkipsIncompressible(t *testing.T) {
	w := &Writer{Compression: true}
	value := make([]byte, 200)
	rand.Read(value)
	for i := 0; i < 200; i++ {
		if err := w.Add(Entry{Key: []byte(fmt.Sprintf("k%04d", i)), Value: value, Seq: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := w.Build()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		e, err := r.Get([]byte(fmt.Sprintf("k%04d", i)))
		if err != nil || e == nil || !bytes.Equal(e.Value, value) {
			t.Fatalf("round trip failed at %d: err=%v", i, err)
		}
	}
}
