package raft

import "testing"

func TestLincheckSequential(t *testing.T) {
	h := &History{}
	id := h.Begin(LinOp{Kind: "put", Key: "k", Value: "1"})
	h.End(id)
	id = h.Begin(LinOp{Kind: "get", Key: "k"})
	h.Record(id, "1")
	h.End(id)
	id = h.Begin(LinOp{Kind: "put", Key: "k", Value: "2"})
	h.End(id)
	id = h.Begin(LinOp{Kind: "get", Key: "k"})
	h.Record(id, "2")
	h.End(id)

	ok, err := h.Linearizable()
	if !ok {
		t.Fatalf("sequential history rejected: %v", err)
	}
}

func TestLincheckStaleReadAfterWrite(t *testing.T) {
	// put v1 completes; put v2 completes; get returns v1 — wall-clock order
	// forbids reading the overwritten value, so this must be rejected.
	h := &History{}
	id := h.Begin(LinOp{Kind: "put", Key: "k", Value: "v1"})
	h.End(id)
	id = h.Begin(LinOp{Kind: "put", Key: "k", Value: "v2"})
	h.End(id)
	id = h.Begin(LinOp{Kind: "get", Key: "k"})
	h.Record(id, "v1")
	h.End(id)

	if ok, _ := h.Linearizable(); ok {
		t.Fatal("stale read after completed overwrite accepted")
	}
}

func TestLincheckConcurrentOverlap(t *testing.T) {
	// A completed put establishes "old"; a second put overlaps a get that
	// returns the old value — the get may linearize before the pending put,
	// so this is legal.
	h := &History{}
	id := h.Begin(LinOp{Kind: "put", Key: "k", Value: "old"})
	h.End(id)
	h.Begin(LinOp{Kind: "put", Key: "k", Value: "new"}) // never completes
	id = h.Begin(LinOp{Kind: "get", Key: "k"})
	h.Record(id, "old")
	h.End(id)

	ok, err := h.Linearizable()
	if !ok {
		t.Fatalf("overlapping get with old value rejected: %v", err)
	}
}

func TestLincheckIncompletePutDropped(t *testing.T) {
	// An invoked-but-never-completed put may take no effect, so a later get
	// missing its value is acceptable.
	h := &History{}
	id := h.Begin(LinOp{Kind: "put", Key: "k", Value: "1"})
	h.End(id)
	id = h.Begin(LinOp{Kind: "put", Key: "k", Value: "2"}) // no End
	id = h.Begin(LinOp{Kind: "get", Key: "k"})
	h.Record(id, "1")
	h.End(id)

	ok, err := h.Linearizable()
	if !ok {
		t.Fatalf("get missing unconfirmed write rejected: %v", err)
	}
}
