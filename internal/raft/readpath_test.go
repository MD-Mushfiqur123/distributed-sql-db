package raft

import (
	"testing"
	"time"
)

// TestPreVoteIsolatedNodeNoDisruption covers the §9.6 scenario: a server
// separated from the majority must keep probing (PreVote) without ever
// incrementing its persistent term, so its rejoin cannot disrupt the healthy
// leader. Without pre-vote the isolated node runs real elections, terms
// climb, and every rejoin forces needless leader step-downs.
func TestPreVoteIsolatedNodeNoDisruption(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	leaderTerm := c.nodes[li].Term()

	// Isolate one follower; the other two keep the leader.
	var iso int = (li + 1) % 3
	var majority []NodeID
	for _, p := range c.peers {
		if p != c.peers[iso] {
			majority = append(majority, p)
		}
	}
	c.net.SetGroups([]NodeID{c.peers[iso]}, majority)

	// ~4-8 election timeouts: without pre-vote the isolated node would run
	// repeated real elections and its term would climb immediately.
	time.Sleep(1200 * time.Millisecond)

	if got := c.nodes[iso].Term(); got != leaderTerm {
		t.Fatalf("isolated node term climbed %d -> %d (pre-vote failed to freeze it)", leaderTerm, got)
	}
	if got := c.nodes[li].Term(); got != leaderTerm {
		t.Fatalf("leader term moved %d -> %d while a follower was isolated (disruption)", leaderTerm, got)
	}
	if !c.nodes[li].IsLeader() {
		t.Fatal("leader stepped down during follower isolation")
	}

	// Majority keeps making progress while the third node is away.
	if err := c.anyKV().Put("during-partition", "ok"); err != nil {
		t.Fatalf("majority write during partition: %v", err)
	}

	// Heal: the frozen-term node rejoins without forcing any election.
	c.net.Heal()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.nodes[iso].CommitIndex() >= c.nodes[li].CommitIndex() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c.nodes[iso].CommitIndex() < c.nodes[li].CommitIndex() {
		t.Fatalf("rejoined node did not catch up: %d < %d",
			c.nodes[iso].CommitIndex(), c.nodes[li].CommitIndex())
	}
	if v, ok, err := c.anyKV().Get("during-partition"); err != nil || !ok || v != "ok" {
		t.Fatalf("post-heal read: %q %v %v", v, ok, err)
	}
	if got := c.nodes[li].Term(); got != leaderTerm {
		t.Fatalf("rejoin bumped the leader term %d -> %d (disruptive rejoin)", leaderTerm, got)
	}
}

// TestReadIndexReadsSkipLog verifies §6.4 in action: reads are served from
// the leader's state machine after a quorum leadership confirmation, without
// appending a log entry. Previously every Get was a logged command.
func TestReadIndexReadsSkipLog(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	kv := c.anyKV()
	if err := kv.Put("k", "v"); err != nil {
		t.Fatalf("put: %v", err)
	}

	leader := c.nodes[li]
	logLen := leader.store.LogLength()
	commit := leader.CommitIndex()

	for i := 0; i < 25; i++ {
		v, ok, err := kv.Get("k")
		if err != nil || !ok || v != "v" {
			t.Fatalf("read %d: %q %v %v", i, v, ok, err)
		}
	}

	if got := leader.store.LogLength(); got != logLen {
		t.Fatalf("reads grew the log: %d -> %d (ReadIndex fast path not used)", logLen, got)
	}
	if got := leader.CommitIndex(); got != commit {
		t.Fatalf("reads moved commitIndex: %d -> %d", commit, got)
	}
}

// TestReadIndexStaleLeaderServesNothing verifies the leadership-confirmation
// half of §6.4: an isolated (stale) leader cannot complete a read barrier —
// it cannot reach a majority — and any read routed at it never returns a
// value that was concurrently overwritten on the majority side.
func TestReadIndexStaleLeaderServesNothing(t *testing.T) {
	c := newTestCluster(t, 3)
	li := c.waitLeader(2 * time.Second)
	stale := c.kvs[li]
	if err := stale.Put("k", "old"); err != nil {
		t.Fatalf("pre-partition put: %v", err)
	}

	c.net.SetGroups([]NodeID{c.peers[li]}, []NodeID{c.peers[(li+1)%3], c.peers[(li+2)%3]})

	if idx, ok := c.nodes[li].ReadBarrier(200 * time.Millisecond); ok {
		t.Fatalf("isolated leader completed a read barrier (readIndex=%d) — split-brain read", idx)
	}

	// Majority overwrites the key, then a client pointed at the stale leader
	// must still observe only the new value.
	var majority *KV
	for i, kv := range c.kvs {
		if i != li {
			majority = kv
			break
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	var putErr error
	for time.Now().Before(deadline) {
		if putErr = majority.Put("k", "new"); putErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if putErr != nil {
		t.Fatalf("majority write: %v", putErr)
	}
	if v, _, err := stale.Get("k"); err != nil || v != "new" {
		t.Fatalf("read via stale leader returned %q (%v) — stale value served", v, err)
	}
}
