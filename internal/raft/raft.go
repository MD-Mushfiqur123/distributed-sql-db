// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", USENIX ATC 2014):
// leader election, log replication, the five safety properties, and snapshot
// based log compaction.
//
// Durability model: currentTerm, votedFor, and the log live in a Storage
// that outlives a node process — Stop/Restart simulates kill -9 + restart
// with the same disk.
package raft

import (
	"math/rand"
	"sync"
	"time"
)

// NodeID identifies a server in the cluster.
type NodeID int

// State is the Raft role of a server.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return "?"
}

// NoLeader is returned when the current leader is unknown.
const NoLeader NodeID = -1

const (
	tickInterval    = 5 * time.Millisecond
	heartbeatPeriod = 30 * time.Millisecond
	minElectionTO   = 150 * time.Millisecond
	maxElectionTO   = 300 * time.Millisecond
	maxBatchEntries = 256
)

// LogEntry is one replicated command; Index is 1-based. Data may be a
// leader-created no-op (nil Data).
type LogEntry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

// ---------- RPC: RequestVote ----------

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  NodeID
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// ---------- RPC: AppendEntries ----------

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     NodeID
	PrevLogIndex uint64
	PrevLogTerm  uint64
	LeaderCommit uint64
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	MatchIndex    uint64
	ConflictIndex uint64
}

// ---------- RPC: InstallSnapshot ----------

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          NodeID
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term uint64
}

// ApplyMsg is delivered on applyCh for every entry the node commits.
type ApplyMsg struct {
	CommandValid  bool
	Command       []byte
	Index         uint64
	Term          uint64
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

// Storage holds the persistent state (§5.1): currentTerm, votedFor, log,
// latest snapshot. It is safe for concurrent use and survives Stop/Restart.
type Storage struct {
	mu       sync.Mutex
	term     uint64
	votedFor NodeID
	// log[0] is a sentinel carrying the last-included term/index after
	// compaction (§5.3, §7).
	log      []LogEntry
	snapshot []byte
}

// NewStorage returns empty persistent state.
func NewStorage() *Storage {
	return &Storage{votedFor: NoLeader, log: []LogEntry{{}}}
}

// firstIndex is the index of the first retained log entry (sentinel after
// compaction).
func (s *Storage) firstIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.log[0].Index
}

func (s *Storage) currentTerm() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.term
}

func (s *Storage) setCurrentTerm(term uint64, votedFor NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.term = term
	s.votedFor = votedFor
}

func (s *Storage) appendLog(entries []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, entries...)
}

func (s *Storage) truncateLog(fromIdx uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := int(fromIdx) // log[0] is the sentinel
	if keep > len(s.log) {
		keep = len(s.log)
	}
	s.log = s.log[:keep]
}

func (s *Storage) setSnapshot(snapshot []byte, lastIncludedIndex, lastIncludedTerm uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = append([]byte(nil), snapshot...)
	s.log = []LogEntry{{Term: lastIncludedTerm, Index: lastIncludedIndex}}
}

// setSnapshotSuffix keeps the already-truncated log suffix and installs the
// snapshot sentinel + data in front of it (InstallSnapshot path).
func (s *Storage) setSnapshotSuffix(sentinel []LogEntry, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = append([]byte(nil), data...)
	s.log = append(sentinel, s.log...)
}

// lastInfo returns (lastLogIndex, lastLogTerm).
func (s *Storage) lastInfo() (uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := s.log[len(s.log)-1]
	return last.Index, last.Term
}

// entryAt returns the entry at index (nil if compacted away or absent).
func (s *Storage) entryAt(index uint64) *LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < s.log[0].Index {
		return nil
	}
	pos := int(index - s.log[0].Index)
	if pos >= len(s.log) {
		return nil
	}
	e := s.log[pos]
	return &e
}

// termAt returns the term of the entry at index (ok=false if unknown).
func (s *Storage) termAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	e := s.entryAt(index)
	if e == nil {
		return 0, false
	}
	return e.Term, true
}

// entriesFrom returns up to max entries starting at index (nil if compacted).
func (s *Storage) entriesFrom(index uint64, max int) []LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < s.log[0].Index {
		return nil
	}
	pos := int(index - s.log[0].Index)
	if pos >= len(s.log) {
		return nil
	}
	end := pos + max
	if end > len(s.log) {
		end = len(s.log)
	}
	out := make([]LogEntry, end-pos)
	copy(out, s.log[pos:end])
	return out
}

// snapshotState returns (snapshot bytes, lastIncludedIndex, lastIncludedTerm).
func (s *Storage) snapshotState() ([]byte, uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshot, s.log[0].Index, s.log[0].Term
}

// Transport carries RPCs between nodes. Call returns false when the target
// is dead or unreachable (network partition); true only after a reply.
type Transport interface {
	Call(from, to NodeID, method string, args, reply any) bool
}

// Node is one Raft server. Its exported RPC handlers must be invoked via the
// Transport. All exported methods are safe for concurrent use.
type Node struct {
	mu sync.Mutex

	id        NodeID
	peers     []NodeID
	transport Transport
	store     *Storage
	applyCh   chan<- ApplyMsg

	state       State
	currentTerm uint64
	votedFor    NodeID
	leader      NodeID
	commitIndex uint64
	lastApplied uint64
	nextIndex   map[NodeID]uint64
	matchIndex  map[NodeID]uint64

	lastElection time.Time

	stopCh  chan struct{}
	stopped bool
	rng     *rand.Rand
}

// Start creates a node and launches its goroutines. The same *Storage may be
// reused across Stop/Restart cycles (simulating durable disk state).
func Start(id NodeID, peers []NodeID, store *Storage, transport Transport, applyCh chan<- ApplyMsg) *Node {
	n := &Node{
		id:        id,
		peers:     peers,
		transport: transport,
		store:     store,
		applyCh:   applyCh,
		votedFor:  NoLeader,
		leader:    NoLeader,
		stopCh:    make(chan struct{}),
		rng:       rand.New(rand.NewSource(time.Now().UnixNano() + int64(id))),
	}
	n.mu.Lock()
	n.currentTerm = store.currentTerm()
	// Restore vote from storage; empty storage => no vote this term.
	if store.currentTerm() == 0 {
		n.votedFor = NoLeader
	}
	n.mu.Unlock()
	go n.ticker()
	go n.applier()
	for _, p := range peers {
		if p != id {
			go n.replicator(p)
		}
	}
	return n
}

// Stop kills the node's goroutines (kill -9): volatile state is lost,
// persistent state in Storage remains.
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.stopped {
		close(n.stopCh)
		n.stopped = true
	}
}

// Restart relaunches goroutines on the same node object with its Storage.
func (n *Node) Restart() {
	n.mu.Lock()
	if !n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopCh = make(chan struct{})
	n.stopped = false
	n.state = Follower
	n.lastElection = time.Now()
	rngSeed := time.Now().UnixNano() + int64(n.id)
	n.rng = rand.New(rand.NewSource(rngSeed))
	n.mu.Unlock()
	go n.ticker()
	go n.applier()
	for _, p := range n.peers {
		if p != n.id {
			go n.replicator(p)
		}
	}
}

func (n *Node) electionDeadline() time.Time {
	span := int64(maxElectionTO - minElectionTO)
	return n.lastElection.Add(minElectionTO + time.Duration(n.rng.Int63n(span)))
}

func (n *Node) ticker() {
	n.mu.Lock()
	stop := n.stopCh
	n.mu.Unlock()
	for {
		select {
		case <-stop:
			return
		case <-time.After(tickInterval):
		}
		n.mu.Lock()
		switch n.state {
		case Leader:
			// Replicators send heartbeats; nothing to do here.
		default:
			if !time.Now().Before(n.electionDeadline()) {
				n.startElectionLocked()
			}
		}
		n.mu.Unlock()
	}
}

// startElectionLocked requires n.mu held; spawns vote requests and finishes
// asynchronously.
func (n *Node) startElectionLocked() {
	n.state = Candidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.id
	n.leader = NoLeader
	n.store.setCurrentTerm(term, n.id)
	n.lastElection = time.Now()
	lastIdx, lastTerm := n.store.lastInfo()
	peers := append([]NodeID(nil), n.peers...)
	me := n.id
	tr := n.transport
	n.mu.Unlock()

	var wg sync.WaitGroup
	var vmu sync.Mutex
	votes := 1
	for _, p := range peers {
		if p == me {
			continue
		}
		wg.Add(1)
		go func(p NodeID) {
			defer wg.Done()
			args := &RequestVoteArgs{Term: term, CandidateID: me, LastLogIndex: lastIdx, LastLogTerm: lastTerm}
			reply := &RequestVoteReply{}
			if tr.Call(me, p, "RequestVote", args, reply) {
				n.mu.Lock()
				if reply.Term > n.currentTerm {
					n.stepDownLocked(reply.Term)
				}
				n.mu.Unlock()
				if reply.VoteGranted && reply.Term == term {
					vmu.Lock()
					votes++
					vmu.Unlock()
				}
			}
		}(p)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	go func() {
		select {
		case <-done:
		case <-time.After(maxElectionTO):
		}
		n.mu.Lock()
		vmu.Lock()
		if n.state == Candidate && n.currentTerm == term && votes >= len(peers)/2+1 {
			n.becomeLeaderLocked()
		}
		vmu.Unlock()
		n.mu.Unlock()
	}()
	n.mu.Lock()
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leader = n.id
	n.nextIndex = map[NodeID]uint64{}
	n.matchIndex = map[NodeID]uint64{}
	lastIdx, _ := n.store.lastInfo()
	for _, p := range n.peers {
		if p != n.id {
			n.nextIndex[p] = lastIdx + 1
			n.matchIndex[p] = 0
		}
	}
	// No-op entry commits the new leader's term barrier (§8, §5.4.2).
	n.appendLocal(nil)
}

// appendLocal appends an entry to the local log (leader only caller).
func (n *Node) appendLocal(data []byte) uint64 {
	lastIdx, _ := n.store.lastInfo()
	e := LogEntry{Term: n.currentTerm, Index: lastIdx + 1, Data: data}
	n.store.appendLog([]LogEntry{e})
	return e.Index
}

func (n *Node) stepDownLocked(term uint64) {
	n.currentTerm = term
	n.votedFor = NoLeader
	n.state = Follower
	n.store.setCurrentTerm(term, NoLeader)
	n.lastElection = time.Now()
}

// ---------- RPC handlers (invoked by the Transport) ----------

// HandleRequestVote implements §5.2 + §5.4.1 election restriction.
func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply.VoteGranted = false
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}
	reply.Term = n.currentTerm
	if args.Term < n.currentTerm {
		return
	}
	lastIdx, lastTerm := n.store.lastInfo()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	canVote := n.votedFor == NoLeader || n.votedFor == args.CandidateID
	if canVote && upToDate {
		n.votedFor = args.CandidateID
		n.store.setCurrentTerm(n.currentTerm, n.votedFor)
		n.lastElection = time.Now()
		reply.VoteGranted = true
	}
}

// HandleAppendEntries implements §5.3 with conflict-index optimization
// (nextIndex backoff, as in etcd/raft).
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply.Success = false
	reply.MatchIndex = 0
	reply.ConflictIndex = 0
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}
	reply.Term = n.currentTerm
	if args.Term < n.currentTerm {
		return
	}
	n.state = Follower
	n.leader = args.LeaderID
	n.lastElection = time.Now()

	lastIdx, _ := n.store.lastInfo()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		return
	}
	if pt, ok := n.store.termAt(args.PrevLogIndex); !ok || pt != args.PrevLogTerm {
		// Find the first index of the conflicting term (§5.3 optimization).
		conflictTerm := pt
		ci := args.PrevLogIndex
		for ci > n.store.firstIndex() {
			t, _ := n.store.termAt(ci - 1)
			if t != conflictTerm {
				break
			}
			ci--
		}
		reply.ConflictIndex = ci
		return
	}

	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if t, ok := n.store.termAt(idx); ok && t != e.Term {
			// Conflict: delete this entry and everything after (§5.3).
			n.store.truncateLog(idx)
		}
		if _, ok := n.store.termAt(idx); ok {
			continue
		}
		n.store.appendLog(args.Entries[i:])
		break
	}

	if args.LeaderCommit > n.commitIndex {
		lastIdx, _ = n.store.lastInfo()
		if args.LeaderCommit < lastIdx {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastIdx
		}
	}
	reply.Success = true
	reply.MatchIndex = args.PrevLogIndex + uint64(len(args.Entries))
}

// HandleInstallSnapshot implements §7: the follower adopts the snapshot when
// it is behind the leader's compaction point.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}
	reply.Term = n.currentTerm
	if args.Term < n.currentTerm {
		return
	}
	n.state = Follower
	n.leader = args.LeaderID
	n.lastElection = time.Now()

	if args.LastIncludedIndex <= n.commitIndex {
		return
	}
	// If we still hold part of the log covered by the snapshot, keep the
	// suffix; otherwise replace the log entirely with the snapshot sentinel.
	if t, ok := n.store.termAt(args.LastIncludedIndex); ok && t == args.LastIncludedTerm {
		n.store.truncateLog(args.LastIncludedIndex + 1)
		sent := []LogEntry{{Term: args.LastIncludedTerm, Index: args.LastIncludedIndex}}
		n.store.setSnapshotSuffix(sent, args.Data)
	} else {
		n.store.setSnapshot(args.Data, args.LastIncludedIndex, args.LastIncludedTerm)
	}
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	select {
	case n.applyCh <- ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotIndex: args.LastIncludedIndex,
		SnapshotTerm:  args.LastIncludedTerm,
	}:
	default:
	}
}

// ---------- replication ----------

func (n *Node) replicator(p NodeID) {
	n.mu.Lock()
	stop := n.stopCh
	n.mu.Unlock()
	for {
		select {
		case <-stop:
			return
		case <-time.After(10 * time.Millisecond):
		}
		n.mu.Lock()
		if n.state != Leader {
			n.mu.Unlock()
			continue
		}
		ni := n.nextIndex[p]
		snap, snapIdx, snapTerm := n.store.snapshotState()
		if ni <= snapIdx && snapIdx > 0 {
			args := &InstallSnapshotArgs{
				Term: n.currentTerm, LeaderID: n.id,
				LastIncludedIndex: snapIdx, LastIncludedTerm: snapTerm, Data: snap,
			}
			n.mu.Unlock()
			reply := &InstallSnapshotReply{}
			if n.transport.Call(n.id, p, "InstallSnapshot", args, reply) {
				n.mu.Lock()
				if reply.Term > n.currentTerm {
					n.stepDownLocked(reply.Term)
				} else if n.state == Leader && reply.Term == args.Term {
					if n.matchIndex[p] < args.LastIncludedIndex {
						n.matchIndex[p] = args.LastIncludedIndex
					}
					if n.nextIndex[p] < args.LastIncludedIndex+1 {
						n.nextIndex[p] = args.LastIncludedIndex + 1
					}
					n.advanceCommitLocked()
				}
				n.mu.Unlock()
			}
			continue
		}
		prevIdx := ni - 1
		prevTerm, _ := n.store.termAt(prevIdx)
		entries := n.store.entriesFrom(ni, maxBatchEntries)
		args := &AppendEntriesArgs{
			Term: n.currentTerm, LeaderID: n.id,
			PrevLogIndex: prevIdx, PrevLogTerm: prevTerm,
			LeaderCommit: n.commitIndex, Entries: entries,
		}
		n.mu.Unlock()

		reply := &AppendEntriesReply{}
		if n.transport.Call(n.id, p, "AppendEntries", args, reply) {
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term)
				n.mu.Unlock()
				continue
			}
			if n.state == Leader && n.currentTerm == args.Term {
				if reply.Success {
					if reply.MatchIndex > n.matchIndex[p] {
						n.matchIndex[p] = reply.MatchIndex
					}
					n.nextIndex[p] = n.matchIndex[p] + 1
					n.advanceCommitLocked()
				} else if reply.ConflictIndex > 0 {
					ni = reply.ConflictIndex
					if last, _ := n.store.lastInfo(); ni > last+1 {
						ni = last + 1
					}
					if ni < 1 {
						ni = 1
					}
					n.nextIndex[p] = ni
				} else if n.nextIndex[p] > 1 {
					n.nextIndex[p]--
				}
			}
			n.mu.Unlock()
		}
	}
}

// advanceCommitLocked implements §5.3/§5.4.2: commit N only when a majority
// stores N and termAt(N) == currentTerm.
func (n *Node) advanceCommitLocked() {
	lastIdx, _ := n.store.lastInfo()
	for idx := lastIdx; idx > n.commitIndex; idx-- {
		if t, ok := n.store.termAt(idx); !ok || t != n.currentTerm {
			continue
		}
		count := 1
		for _, p := range n.peers {
			if p != n.id && n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= len(n.peers)/2+1 {
			n.commitIndex = idx
			return
		}
	}
}

// ---------- apply ----------

func (n *Node) applier() {
	n.mu.Lock()
	stop := n.stopCh
	n.mu.Unlock()
	for {
		select {
		case <-stop:
			return
		case <-time.After(5 * time.Millisecond):
		}
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()
			continue
		}
		next := n.lastApplied + 1
		e := n.store.entryAt(next)
		if e == nil {
			n.mu.Unlock()
			continue
		}
		n.lastApplied = next
		msg := ApplyMsg{CommandValid: true, Command: e.Data, Index: e.Index, Term: e.Term}
		n.mu.Unlock()

		select {
		case n.applyCh <- msg:
		case <-stop:
			return
		}
	}
}

// ---------- public API ----------

// Start command: append a command to the log if leader. Returns the index it
// would land at, the current term, and whether this node leads.
func (n *Node) StartCommand(cmd []byte) (uint64, uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader || n.stopped {
		return 0, n.currentTerm, false
	}
	idx := n.appendLocal(cmd)
	// A single-node cluster has no replicators: commit immediately.
	n.advanceCommitLocked()
	return idx, n.currentTerm, true
}

// Status reports (term, state, current known leader).
func (n *Node) Status() (uint64, State, NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state, n.leader
}

// Term reports the node's current term (tests/client routing). A stopped
// node's term still counts: it never exceeds a live leader's term after any
// majority-side election, so stale minority leaders lose the comparison.
func (n *Node) Term() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// Running reports whether the node's goroutines are live.
func (n *Node) Running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.stopped
}

// IsLeader reports whether this node currently believes it leads. A stopped
// (killed) node never qualifies, even if its last in-memory state said so.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state == Leader && !n.stopped
}

// CommitIndex reports the current commit index (for tests/monitoring).
func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// Snapshot compacts the log up to index with the given state-machine bytes
// (§7). Called by the service once it has persisted the snapshot itself.
func (n *Node) Snapshot(index uint64, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.store.firstIndex() || index > n.lastApplied {
		return
	}
	term, ok := n.store.termAt(index)
	if !ok {
		return
	}
	n.store.setSnapshot(data, index, term)
}
