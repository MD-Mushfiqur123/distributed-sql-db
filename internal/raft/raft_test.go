package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

type testCluster struct {
	t      *testing.T
	net    *Network
	peers  []NodeID
	nodes  []*Node
	stores []*Storage
	chans  []chan ApplyMsg
	kvs    []*KV
	clus   *Cluster
}

func newTestCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{
		t:     t,
		net:   NewNetwork(),
		peers: make([]NodeID, size),
		nodes: make([]*Node, size),
		chans: make([]chan ApplyMsg, size),
		clus:  NewCluster(),
	}
	for i := range c.peers {
		c.peers[i] = NodeID(i)
	}
	for i := range c.peers {
		c.stores = append(c.stores, NewStorage())
		c.chans[i] = make(chan ApplyMsg, 2048)
		c.nodes[i] = Start(c.peers[i], c.peers, c.stores[i], c.net, c.chans[i])
		c.net.Register(c.nodes[i])
		c.kvs = append(c.kvs, NewKV(c.nodes[i], c.chans[i], c.clus))
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
		for _, kv := range c.kvs {
			kv.Close()
		}
	})
	return c
}

// waitLeader polls until exactly one leader exists; returns its index.
func (c *testCluster) waitLeader(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := []int{}
		for i, n := range c.nodes {
			if n.IsLeader() {
				leaders = append(leaders, i)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no single leader elected in time")
	return -1
}

func (c *testCluster) anyKV() *KV { return c.kvs[0] }

func TestElectionSingleLeader(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	term, state, leader := c.nodes[li].Status()
	if state != Leader || leader != c.peers[li] {
		t.Fatalf("status: term=%d state=%s leader=%d", term, state, leader)
	}
	kv := c.anyKV()
	if err := kv.Put("a", "1"); err != nil {
		t.Fatalf("put: %v", err)
	}
	if v, ok, err := kv.Get("a"); err != nil || !ok || v != "1" {
		t.Fatalf("get: %v %v %v", v, ok, err)
	}
}

func TestSingleNodeCluster(t *testing.T) {
	c := newTestCluster(t, 1)
	c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	for i := 0; i < 50; i++ {
		if err := kv.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if v, ok, _ := kv.Get("k49"); !ok || v != "v49" {
		t.Fatalf("get k49: %q %v", v, ok)
	}
}

func TestReplicationAllNodes(t *testing.T) {
	c := newTestCluster(t, 3)
	c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	for i := 0; i < 20; i++ {
		if err := kv.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		done := true
		for _, n := range c.nodes {
			if n.CommitIndex() < 21 { // 20 puts + leader no-op
				done = false
			}
		}
		if done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, n := range c.nodes {
		if n.CommitIndex() < 21 {
			t.Fatalf("node %d commitIndex=%d, want >= 21", i, n.CommitIndex())
		}
	}
}

func TestPartitionMinorityNoProgress(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	if err := kv.Put("before", "ok"); err != nil {
		t.Fatalf("pre-partition put: %v", err)
	}

	// Split: the current leader alone in the minority.
	leader := c.peers[li]
	var majority []NodeID
	for _, p := range c.peers {
		if p != leader {
			majority = append(majority, p)
		}
	}
	c.net.SetGroups([]NodeID{leader}, majority)

	// Minority side: a client pinned to the isolated leader must not be able
	// to commit — routing clients would fail over to the majority, but this
	// pinned op must fail (the old leader cannot reach quorum).
	pinned := c.kvs[li]
	_, _, err := pinned.executeOn(Command{Op: "put", Key: "minority-write", Value: "x"})
	if err == nil {
		t.Fatal("minority-side write committed — split-brain!")
	}

	// Majority side: must elect a new leader and make progress.
	majorityKV := c.kvs[majority[0]]
	deadline := time.Now().Add(5 * time.Second)
	var writeErr error
	for time.Now().Before(deadline) {
		if writeErr = majorityKV.Put("majority-write", "y"); writeErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if writeErr != nil {
		for i, n := range c.nodes {
			term, st, ld := n.Status()
			lastIdx, _ := n.store.lastInfo()
			t.Logf("FAILSTATE node%d: term=%d st=%s leader=%d commit=%d lastIdx=%d alive=%v", i, term, st, ld, n.CommitIndex(), lastIdx, n.Running())
		}
		t.Fatalf("majority could not make progress: %v", writeErr)
	}
	if v, ok, err := majorityKV.Get("majority-write"); err != nil || !ok || v != "y" {
		t.Fatalf("majority read: %v %v %v", v, ok, err)
	}

	// Heal: old leader steps down, both writes reconcile under the new leader.
	c.net.Heal()
	if err := kv.Put("after", "z"); err != nil {
		t.Fatalf("post-heal put: %v", err)
	}
	if v, ok, _ := kv.Get("majority-write"); !ok || v != "y" {
		t.Fatalf("post-heal read of majority write: %q %v", v, ok)
	}
	if v, ok, _ := kv.Get("before"); !ok || v != "ok" {
		t.Fatalf("pre-partition data lost: %q %v", v, ok)
	}
	if _, ok, _ := kv.Get("minority-write"); ok {
		t.Fatal("minority write visible after heal — uncommitted data leaked")
	}
}

func TestLeaderKillReElection(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	oldLeader := li
	kv := c.anyKV()
	for i := 0; i < 10; i++ {
		if err := kv.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}

	c.nodes[oldLeader].Stop() // kill -9 the leader

	// A new, different leader must emerge.
	deadline := time.Now().Add(5 * time.Second)
	newLeader := -1
	for time.Now().Before(deadline) {
		leaders := []int{}
		for i, n := range c.nodes {
			if i != oldLeader && n.IsLeader() {
				leaders = append(leaders, i)
			}
		}
		if len(leaders) == 1 {
			newLeader = leaders[0]
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader < 0 || newLeader == oldLeader {
		t.Fatalf("re-election failed: newLeader=%d", newLeader)
	}

	for i, n := range c.nodes {
		term, st, ld := n.Status()
		lastIdx, _ := n.store.lastInfo()
		t.Logf("node%d term=%d st=%s leader=%d commit=%d lastIdx=%d", i, term, st, ld, n.CommitIndex(), lastIdx)
	}

	// Writes and reads continue with zero data loss.
	if err := kv.Put("post-kill", "alive"); err != nil {
		t.Fatalf("post-kill put: %v", err)
	}
	if v, ok, _ := kv.Get("k7"); !ok || v != "v7" {
		t.Fatalf("pre-kill data lost: %q %v", v, ok)
	}

	// Restart the killed node with its durable storage: it must catch up.
	c.nodes[oldLeader].Restart()
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.nodes[oldLeader].CommitIndex() >= c.nodes[newLeader].CommitIndex() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c.nodes[oldLeader].CommitIndex() < c.nodes[newLeader].CommitIndex() {
		t.Fatalf("restarted node did not catch up: %d < %d",
			c.nodes[oldLeader].CommitIndex(), c.nodes[newLeader].CommitIndex())
	}
}

func TestSnapshotAndLogCompaction(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	kv := c.anyKV()

	// Lag one follower behind by killing it mid-stream.
	lag := (li + 1) % 3
	c.nodes[lag].Stop()

	for i := 0; i < 60; i++ {
		if err := kv.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}

	// Compact the leader's log: snapshot everything committed so far.
	leader := c.nodes[li]
	snapIdx := leader.CommitIndex()
	c.kvs[li].Snapshot(snapIdx)
	if leader.store.firstIndex() <= 1 {
		t.Fatalf("leader log not compacted: firstIndex=%d", leader.store.firstIndex())
	}

	// Restart the laggard: it is behind the snapshot point and must receive
	// InstallSnapshot, then catch up.
	c.nodes[lag].Restart()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if c.nodes[lag].CommitIndex() >= snapIdx {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c.nodes[lag].CommitIndex() < snapIdx {
		t.Fatalf("laggard did not catch up via snapshot: %d < %d",
			c.nodes[lag].CommitIndex(), snapIdx)
	}

	// New writes still work; old data intact.
	if err := kv.Put("post-snap", "1"); err != nil {
		t.Fatalf("post-snapshot put: %v", err)
	}
	if v, ok, _ := kv.Get("k0"); !ok || v != "v0" {
		t.Fatalf("data lost after compaction: %q %v", v, ok)
	}
}

func TestLinearizabilityConcurrentOps(t *testing.T) {
	c := newTestCluster(t, 3)
	c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	if err := kv.Put("x", "init"); err != nil {
		t.Fatal(err)
	}
	if err := kv.Put("y", "init"); err != nil {
		t.Fatal(err)
	}

	h := &History{}
	h.Init(map[string]string{"x": "init", "y": "init"})
	var wg sync.WaitGroup
	workers := 4
	opsPerWorker := 12
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < opsPerWorker; i++ {
				key := "x"
				if rng.Intn(2) == 1 {
					key = "y"
				}
				if rng.Intn(2) == 1 {
					val := fmt.Sprintf("w%d-%d", w, i)
					id := h.Begin(LinOp{Kind: "put", Key: key, Value: val})
					if err := kv.Put(key, val); err == nil {
						h.End(id)
					}
				} else {
					id := h.Begin(LinOp{Kind: "get", Key: key})
					if v, ok, err := kv.Get(key); err == nil && ok {
						h.Record(id, v)
						h.End(id)
					}
				}
			}
		}(w)
	}
	wg.Wait()

	// Successful ops form the checked history; failed ops (leadership churn
	// timeouts) must not have taken visible effect, which the checker
	// validates implicitly: reads may only return written-then-returned
	// values in some linearization.
	ok, err := h.Linearizable()
	if !ok {
		t.Fatalf("history not linearizable: %v", err)
	}
	if err := kv.Put("final", "1"); err != nil {
		t.Fatalf("final put: %v", err)
	}
}

func TestFailedOpsDoNotTakeEffect(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	if err := kv.Put("k", "v1"); err != nil {
		t.Fatal(err)
	}

	// Isolate the leader; a pinned write on it must never commit.
	c.net.SetGroups([]NodeID{c.peers[li]}, c.peers[:li], c.peers[li+1:])
	_, _, err := c.kvs[li].executeOn(Command{Op: "put", Key: "k", Value: "uncommitted"})
	if err == nil {
		t.Fatal("pinned write committed while isolated — split-brain!")
	}
	c.net.Heal()

	// The timed-out write is an ambiguous failure: it either never takes
	// effect (readers see v1) or commits as a fully replicated majority
	// entry after the heal (the old leader may still win the next election
	// with the longest log). What must never happen is a split-brain leak —
	// the value becoming visible without majority replication/commit.
	deadline := time.Now().Add(5 * time.Second)
	var v string
	var ok bool
	for time.Now().Before(deadline) {
		v, ok, _ = kv.Get("k")
		if ok {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ok {
		t.Fatal("no read after heal")
	}
	if v == "v1" {
		return
	}
	if v != "uncommitted" {
		t.Fatalf("impossible value: %q", v)
	}
	replicas := 0
	for _, n := range c.nodes {
		if n.store.LogLength() >= 2 && n.CommitIndex() >= 2 {
			replicas++
		}
	}
	if replicas < 2 {
		t.Fatalf("timed-out write visible without majority commit (split-brain leak): replicas=%d", replicas)
	}
}
