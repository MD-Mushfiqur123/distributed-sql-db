package raft

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// Command is the replicated state-machine command.
//
// A batch (Ops non-empty) applies all its sub-commands atomically: it is one
// log entry, so every replica applies the whole batch or none of it. This is
// the hook 2PC uses to make a shard's commit (data writes + status marker)
// a single durable act.
type Command struct {
	Op    string    `json:"op"` // "put" | "del" | "get" | "batch"
	Key   string    `json:"k"`
	Value string    `json:"v,omitempty"`
	Ops   []Command `json:"ops,omitempty"`
}

// Cluster ties the per-node KV services together for client routing.
type Cluster struct {
	mu  sync.Mutex
	kvs map[NodeID]*KV
}

// NewCluster creates an empty client routing table.
func NewCluster() *Cluster { return &Cluster{kvs: map[NodeID]*KV{}} }

func (c *Cluster) register(kv *KV) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kvs[kv.self.id] = kv
}

// leaderKV returns the KV service of the current leader (polls briefly).
// Multiple nodes may self-declare during a partition (a stale minority leader
// keeps its state until it sees a higher term); prefer the one with the
// highest term — after a majority election it always wins the comparison.
func (c *Cluster) leaderKV() *KV {
	for attempt := 0; attempt < 60; attempt++ {
		c.mu.Lock()
		var found *KV
		for _, kv := range c.kvs {
			if kv.self.IsLeader() && (found == nil || kv.self.Term() > found.self.Term()) {
				found = kv
			}
		}
		c.mu.Unlock()
		if found != nil {
			return found
		}
		time.Sleep(25 * time.Millisecond)
	}
	return nil
}

// result is the applied outcome of one log entry.
type result struct {
	term uint64
	val  string
	ok   bool
}

// KV is a linearizable key/value service on top of one Raft node. Writes go
// through the log; reads take the ReadIndex fast path (§6.4) — the leader
// confirms its leadership with a quorum heartbeat round, waits until the
// state machine has applied readIndex, then serves from local state — and
// fall back to the log-based scheme (§8) when the barrier fails.
//
// Waiters are registered against an apply-result map rather than a future
// channel: the entry may commit and apply before the client starts waiting,
// so results must be retrievable after the fact.
type KV struct {
	self    *Node
	mu      sync.Mutex
	m       map[string]string
	applied uint64
	results map[uint64]result
	applyCh <-chan ApplyMsg
	cluster *Cluster
	stopped bool
}

// NewKV creates the service for one node (its own apply channel) and
// registers it with the cluster router.
func NewKV(self *Node, applyCh <-chan ApplyMsg, cluster *Cluster) *KV {
	kv := &KV{
		self:    self,
		m:       map[string]string{},
		results: map[uint64]result{},
		applyCh: applyCh,
		cluster: cluster,
	}
	cluster.register(kv)
	go kv.applyLoop()
	return kv
}

func (kv *KV) applyLoop() {
	for msg := range kv.applyCh {
		kv.mu.Lock()
		if kv.stopped {
			kv.mu.Unlock()
			return
		}
		switch {
		case msg.SnapshotValid:
			var m map[string]string
			if json.Unmarshal(msg.Snapshot, &m) == nil {
				kv.m = m
			}
			kv.applied = msg.SnapshotIndex
		case msg.CommandValid:
			var cmd Command
			if json.Unmarshal(msg.Command, &cmd) == nil {
				for _, sub := range cmd.flatten() {
					switch sub.Op {
					case "put":
						kv.m[sub.Key] = sub.Value
					case "del":
						delete(kv.m, sub.Key)
					}
				}
				_, ok := kv.m[cmd.Key]
				kv.results[msg.Index] = result{term: msg.Term, val: kv.m[cmd.Key], ok: ok}
				kv.applied = msg.Index
				if len(kv.results) > 4096 {
					for idx := range kv.results {
						if idx < msg.Index-2048 {
							delete(kv.results, idx)
						}
					}
				}
			}
		}
		kv.mu.Unlock()
	}
}

// flatten returns the command's sub-commands (a batch's Ops, or itself).
func (c Command) flatten() []Command {
	if c.Op == "batch" && len(c.Ops) > 0 {
		return c.Ops
	}
	return []Command{c}
}

// Batch applies sub-commands atomically (blocks until committed and applied).
func (kv *KV) Batch(ops []Command) error {
	_, _, err := kv.execute(Command{Op: "batch", Ops: ops})
	return err
}

// executeOn runs the command on this node's KV (must be the leader).
func (kv *KV) executeOn(cmd Command) (string, bool, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return "", false, err
	}
	idx, term, ok := kv.self.StartCommand(raw)
	if !ok {
		return "", false, fmt.Errorf("raft: not leader")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		kv.mu.Lock()
		r, have := kv.results[idx]
		kv.mu.Unlock()
		if have {
			if r.term != term {
				return "", false, fmt.Errorf("raft: lost leadership (index %d overwritten)", idx)
			}
			return r.val, r.ok, nil
		}
		if time.Now().After(deadline) {
			return "", false, fmt.Errorf("raft: operation timed out (index %d)", idx)
		}
		time.Sleep(4 * time.Millisecond)
	}
}

// execute routes the command to the current leader with retries.
func (kv *KV) execute(cmd Command) (string, bool, error) {
	for attempt := 0; attempt < 3; attempt++ {
		leader := kv.cluster.leaderKV()
		if leader == nil {
			return "", false, fmt.Errorf("raft: no leader")
		}
		val, ok, err := leader.executeOn(cmd)
		if err == nil {
			return val, ok, nil
		}
		time.Sleep(60 * time.Millisecond)
	}
	return "", false, fmt.Errorf("raft: operation failed after retries")
}

// Put stores a key (blocks until committed and applied).
func (kv *KV) Put(k, v string) error {
	_, _, err := kv.execute(Command{Op: "put", Key: k, Value: v})
	return err
}

// Delete removes a key (blocks until committed).
func (kv *KV) Delete(k string) error {
	_, _, err := kv.execute(Command{Op: "del", Key: k})
	return err
}

// Get reads a key linearizably: ReadIndex fast path first (no log entry, no
// disk write), falling back to the log-based scheme when the leadership
// barrier fails (partition, lost leadership, no quorum).
func (kv *KV) Get(k string) (string, bool, error) {
	if v, ok, err := kv.readLocal(k); err == nil {
		return v, ok, nil
	}
	return kv.execute(Command{Op: "get", Key: k})
}

// readLocal serves a read on the current leader via the §6.4 ReadIndex
// protocol: ReadBarrier confirms quorum leadership at readIndex = commitIndex,
// then the caller waits until the state machine has applied readIndex before
// touching local state. Any failure returns an error so Get can fall back.
func (kv *KV) readLocal(k string) (string, bool, error) {
	leader := kv.cluster.leaderKV()
	if leader == nil {
		return "", false, fmt.Errorf("raft: no leader")
	}
	readIndex, ok := leader.self.ReadBarrier(500 * time.Millisecond)
	if !ok {
		return "", false, fmt.Errorf("raft: read barrier failed")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		leader.mu.Lock()
		applied := leader.applied
		if applied >= readIndex {
			v, have := leader.m[k]
			leader.mu.Unlock()
			return v, have, nil
		}
		leader.mu.Unlock()
		if time.Now().After(deadline) {
			return "", false, fmt.Errorf("raft: read index wait timed out (applied %d < %d)", applied, readIndex)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Close stops the apply loop (tests).
func (kv *KV) Close() {
	kv.mu.Lock()
	kv.stopped = true
	kv.mu.Unlock()
}

// Snapshot serializes the state machine and asks the node to compact the log.
func (kv *KV) Snapshot(index uint64) {
	kv.mu.Lock()
	raw, _ := json.Marshal(kv.m)
	kv.mu.Unlock()
	kv.self.Snapshot(index, raw)
}
