package raft

import (
	"sync"
	"time"
)

// Network is an in-memory, lossless transport with explicit failure
// injection: partitions (groups of nodes that cannot reach each other) and
// node kills (Call returns false for dead nodes, like a connection refusal
// after kill -9).
type Network struct {
	mu      sync.Mutex
	nodes   map[NodeID]*Node
	groups  [][]NodeID
	latency time.Duration
}

// NewNetwork creates an empty, fully connected network.
func NewNetwork() *Network {
	return &Network{nodes: map[NodeID]*Node{}}
}

// Register makes a node reachable on the network.
func (nt *Network) Register(n *Node) {
	nt.mu.Lock()
	defer nt.mu.Unlock()
	nt.nodes[n.id] = n
}

// SetGroups installs a partition: nodes may only talk within their own group.
func (nt *Network) SetGroups(groups ...[]NodeID) {
	nt.mu.Lock()
	defer nt.mu.Unlock()
	nt.groups = groups
}

// Heal removes any partition.
func (nt *Network) Heal() {
	nt.mu.Lock()
	defer nt.mu.Unlock()
	nt.groups = nil
}

// SetLatency injects uniform RPC delay (fault injection: network delay).
func (nt *Network) SetLatency(d time.Duration) {
	nt.mu.Lock()
	defer nt.mu.Unlock()
	nt.latency = d
}

func (nt *Network) reachable(from, to NodeID) bool {
	if from == to {
		return true
	}
	if len(nt.groups) == 0 {
		return true
	}
	for _, g := range nt.groups {
		inFrom, inTo := false, false
		for _, id := range g {
			if id == from {
				inFrom = true
			}
			if id == to {
				inTo = true
			}
		}
		if inFrom && inTo {
			return true
		}
	}
	return false
}

// Call delivers one RPC synchronously. False means the RPC did not complete
// (target dead or partitioned) — the caller treats it as a timeout.
func (nt *Network) Call(from, to NodeID, method string, args, reply any) bool {
	nt.mu.Lock()
	n := nt.nodes[to]
	lat := nt.latency
	live := false
	if n != nil {
		n.mu.Lock()
		live = !n.stopped
		n.mu.Unlock()
	}
	ok := n != nil && live && nt.reachable(from, to)
	nt.mu.Unlock()
	if !ok {
		return false
	}
	if lat > 0 {
		time.Sleep(lat)
	}
	switch method {
	case "RequestVote":
		n.HandleRequestVote(args.(*RequestVoteArgs), reply.(*RequestVoteReply))
	case "PreVote":
		n.HandlePreVote(args.(*PreVoteArgs), reply.(*PreVoteReply))
	case "AppendEntries":
		n.HandleAppendEntries(args.(*AppendEntriesArgs), reply.(*AppendEntriesReply))
	case "InstallSnapshot":
		n.HandleInstallSnapshot(args.(*InstallSnapshotArgs), reply.(*InstallSnapshotReply))
	default:
		return false
	}
	return true
}
