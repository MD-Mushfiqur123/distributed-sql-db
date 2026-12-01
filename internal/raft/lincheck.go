package raft

import (
	"fmt"
	"sync"
)

// Linearizability checking (Phillipa Wing & Alan Gong's technique, as
// popularized by Jepsen's Knossos): a history of concurrent KV operations is
// linearizable iff the operations can be ordered such that
//
//   - each op takes effect somewhere between its invocation and its response,
//   - each read observes the value of the latest preceding write.
//
// The DFS below tries every such ordering with backtracking. Histories here
// are small (tens of ops), so exhaustive search with backtracking is fine.

// LinOp is one recorded operation.
type LinOp struct {
	Kind  string // "put" | "get"
	Key   string
	Value string // written value (put) or returned value (get)
}

// LinEvent marks invocation/response of an op in wall-clock order.
type LinEvent struct {
	OpIndex int
	Invoke  bool
}

// History records the concurrent execution; built via Begin/End.
type History struct {
	mu     sync.Mutex
	init   map[string]string // state before the first recorded op
	ops    []LinOp
	events []LinEvent
}

// Init seeds the state present before the recorded history began (values
// written by prior, unrecorded operations).
func (h *History) Init(state map[string]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.init = state
}

// Begin records an invocation; returns the op index.
func (h *History) Begin(op LinOp) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := len(h.ops)
	h.ops = append(h.ops, op)
	h.events = append(h.events, LinEvent{OpIndex: idx, Invoke: true})
	return idx
}

// Record sets the returned value of a get op (must be called before End).
func (h *History) Record(opIndex int, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops[opIndex].Value = value
}

// End records a response.
func (h *History) End(opIndex int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, LinEvent{OpIndex: opIndex, Invoke: false})
}

// Linearizable reports whether the recorded history is linearizable.
func (h *History) Linearizable() (bool, error) {
	h.mu.Lock()
	ops := append([]LinOp(nil), h.ops...)
	events := append([]LinEvent(nil), h.events...)
	h.mu.Unlock()

	// Sanity: every op invoked exactly once, returned at most once.
	invokedCount := map[int]int{}
	returned := map[int]bool{}
	for _, e := range events {
		if e.Invoke {
			invokedCount[e.OpIndex]++
		} else {
			if returned[e.OpIndex] {
				return false, fmt.Errorf("lincheck: op %d responded twice", e.OpIndex)
			}
			returned[e.OpIndex] = true
		}
	}
	for i, c := range invokedCount {
		if c != 1 {
			return false, fmt.Errorf("lincheck: op %d invoked %d times", i, c)
		}
	}

	state := map[string]string{}
	for k, v := range h.init {
		state[k] = v
	}
	linearized := make([]bool, len(ops))
	// invokedAt[pos] = ops whose invocation event occurred at or before
	// events[pos]. Derived from the event order and never mutated, so
	// backtracking cannot leave a stale "pending" flag behind (a stale flag
	// would let an op linearize before it was even invoked, breaking the
	// real-time-order constraint and producing false acceptances).
	invAt := make([][]bool, len(events)+1)
	cur := make([]bool, len(ops))
	for pos, e := range events {
		cur[e.OpIndex] = true
		invAt[pos] = append([]bool(nil), cur...)
	}
	ok := linDFS(ops, events, invAt, 0, state, linearized)
	return ok, nil
}

func applyOp(state map[string]string, op LinOp) map[string]string {
	next := make(map[string]string, len(state)+1)
	for k, v := range state {
		next[k] = v
	}
	next[op.Key] = op.Value
	return next
}

func linDFS(ops []LinOp, events []LinEvent, invAt [][]bool, pos int, state map[string]string, linearized []bool) bool {
	if pos == len(events) {
		return true
	}
	e := events[pos]

	if e.Invoke {
		// Invocation: the op enters the in-flight set (linearizable any time
		// before its response).
		return linDFS(ops, events, invAt, pos+1, state, linearized)
	}

	// Response of an op already linearized earlier (flushed as another
	// response's "pending write first"): nothing left to do.
	if linearized[e.OpIndex] {
		return linDFS(ops, events, invAt, pos+1, state, linearized)
	}

	// Response of op e.OpIndex: it must be linearized before its response
	// takes effect; other pending (invoked, unresponded) writes may also be
	// linearized first.
	op := ops[e.OpIndex]
	invoked := invAt[pos]
	if op.Kind == "get" {
		if state[op.Key] == op.Value {
			linearized[e.OpIndex] = true
			if linDFS(ops, events, invAt, pos+1, state, linearized) {
				return true
			}
			linearized[e.OpIndex] = false
		}
	} else {
		linearized[e.OpIndex] = true
		if linDFS(ops, events, invAt, pos+1, applyOp(state, op), linearized) {
			return true
		}
		linearized[e.OpIndex] = false
	}
	// Alternatively, linearize some other pending write before this response
	// and retry (only ops invoked at or before this point qualify).
	for i, other := range ops {
		if i == e.OpIndex || linearized[i] || !invoked[i] || other.Kind != "put" {
			continue
		}
		linearized[i] = true
		if linDFS(ops, events, invAt, pos, applyOp(state, other), linearized) {
			return true
		}
		linearized[i] = false
	}
	return false
}
