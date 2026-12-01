package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func openTemp(t *testing.T) (*Log, string) {
	t.Helper()
	dir := t.TempDir()
	l, n, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("fresh WAL records = %d", n)
	}
	return l, dir
}

func replayAll(t *testing.T, dir string) []Record {
	t.Helper()
	l, n, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var recs []Record
	got, err := l.Replay(func(r Record) error {
		recs = append(recs, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != n {
		t.Fatalf("replayed %d, validateExisting counted %d", got, n)
	}
	return recs
}

func TestAppendReplay(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("a"), []byte("va"), false)
	l.Append(TypePut, []byte("b"), []byte("vb"), false)
	l.Append(TypeDelete, []byte("a"), nil, false)
	l.Close()

	recs := replayAll(t, dir)
	if len(recs) != 3 {
		t.Fatalf("replayed %d records", len(recs))
	}
	if recs[2].Type != TypeDelete || recs[2].Value != nil {
		t.Fatalf("bad tombstone record: %+v", recs[2])
	}
	if !bytes.Equal(recs[0].Key, []byte("a")) || !bytes.Equal(recs[0].Value, []byte("va")) {
		t.Fatalf("bad record: %+v", recs[0])
	}
}

func TestTornTailTruncated(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("k1"), []byte("v1"), false)
	l.Append(TypePut, []byte("k2"), []byte("v2"), false)
	l.Close()

	path := filepath.Join(dir, "wal.log")
	raw, _ := os.ReadFile(path)
	// Simulate kill -9 mid-append: keep first record + partial header of second.
	if err := os.WriteFile(path, raw[:15], 0o644); err != nil {
		t.Fatal(err)
	}

	recs := replayAll(t, dir)
	if len(recs) != 1 || !bytes.Equal(recs[0].Key, []byte("k1")) {
		t.Fatalf("expected only k1 after torn tail, got %+v", recs)
	}
	// File must be truncated so new appends start clean.
	l2, n, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	l2.Append(TypePut, []byte("k3"), []byte("v3"), true)
	l2.Close()
	recs = replayAll(t, dir)
	if n != 1 || len(recs) != 2 {
		t.Fatalf("after truncate+append: n=%d recs=%d", n, len(recs))
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("k1"), []byte("v1"), false)
	l.Append(TypePut, []byte("k2"), []byte("v2"), false)
	l.Close()

	path := filepath.Join(dir, "wal.log")
	raw, _ := os.ReadFile(path)
	raw[headerSize+0] ^= 0xff // corrupt first payload byte of record 1
	os.WriteFile(path, raw, 0o644)

	recs := replayAll(t, dir)
	if len(recs) != 0 {
		t.Fatalf("expected 0 records after corruption, got %d", len(recs))
	}
}

func TestZeroLengthNotRecord(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("k1"), []byte("v1"), false)
	l.Close()

	path := filepath.Join(dir, "wal.log")
	raw, _ := os.ReadFile(path)
	zero := make([]byte, 64)
	os.WriteFile(path, append(raw, zero...), 0o644)

	recs := replayAll(t, dir)
	if len(recs) != 1 {
		t.Fatalf("zero region must terminate replay, got %d", len(recs))
	}
}

func TestRotateResetsLog(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("k1"), []byte("v1"), false)
	flushed, err := l.Rotate()
	if err != nil {
		t.Fatal(err)
	}
	if flushed == "" || !strings.HasSuffix(flushed, ".flushed") {
		t.Fatalf("Rotate must return a .flushed path, got %q", flushed)
	}
	recs := replayAll(t, dir)
	if len(recs) != 0 {
		t.Fatalf("rotated log must be empty, got %d", len(recs))
	}
	l.Append(TypePut, []byte("k2"), []byte("v2"), true)
	l.Close()
	recs = replayAll(t, dir)
	if len(recs) != 1 || !bytes.Equal(recs[0].Key, []byte("k2")) {
		t.Fatalf("post-rotate append lost: %+v", recs)
	}
}

func TestRotateRetainsFlushedSegment(t *testing.T) {
	l, dir := openTemp(t)
	l.Append(TypePut, []byte("a"), []byte("1"), true)
	l.Append(TypePut, []byte("b"), []byte("2"), true)
	flushed, err := l.Rotate()
	if err != nil {
		t.Fatal(err)
	}
	l.Append(TypePut, []byte("c"), []byte("3"), false)
	l.Close()

	if _, err := os.Stat(flushed); err != nil {
		t.Fatalf("flushed segment must be retained: %v", err)
	}

	var got []string
	_, err = ReplayFlushed(dir, func(r Record) error {
		got = append(got, string(r.Key))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("flushed replay wrong: %v", got)
	}
}

func TestReplayFlushedMultipleSegmentsInOrder(t *testing.T) {
	l, dir := openTemp(t)
	for i := 0; i < 3; i++ {
		l.Append(TypePut, []byte(fmt.Sprintf("k%d", i)), []byte("v"), true)
		l.Rotate()
	}
	l.Close()

	var order []string
	_, err := ReplayFlushed(dir, func(r Record) error {
		order = append(order, string(r.Key))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"k0", "k1", "k2"}
	if !slices.Equal(order, want) {
		t.Fatalf("segment replay order wrong: got %v want %v", order, want)
	}
}

func TestSyncDurability(t *testing.T) {
	l, dir := openTemp(t)
	for i := 0; i < 100; i++ {
		if err := l.Append(TypePut, []byte("key"), []byte("value"), true); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	recs := replayAll(t, dir)
	if len(recs) != 100 {
		t.Fatalf("synced records lost: %d", len(recs))
	}
}
