// Package distributed layers sharding, two-phase-commit transactions, and
// fault injection on top of the Raft layer (Phase 2.6).
//
// Architecture: the keyspace is split into N shards by hash; each shard is
// an independent Raft group of R replicas. Cross-shard transactions run
// two-phase commit (presumed-abort variant): data is applied to real keys
// only in the commit phase, one atomic Raft batch per shard, so a shard
// never holds uncommitted effects and crash recovery needs no undo pass —
// only the coordinator's decision record.
//
// Fault-injection fidelity: partitions, RPC latency, and node kill/restart
// are simulated in memory (raft.Network + Node.Stop/Restart). Disk-full and
// slow-disk faults need a real filesystem and are out of scope here; the
// LSM layer's fsync path is tested separately (STORAGE.md §2.2).
package distributed

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vibe/distributed-sql-db/internal/raft"
)

const (
	prepMark  = "~t%d.%d.p" // per-shard prepare marker (shard-local)
	statMark  = "~t%d.%d.s" // per-shard status: "c" | "a"
	coordMark = "~c%d"      // coordinator decision record
)

// Shard is one Raft group owning a slice of the keyspace.
type Shard struct {
	index   int
	ids     []raft.NodeID
	nodes   []*raft.Node
	stores  []*raft.Storage
	chans   []chan raft.ApplyMsg
	cluster *raft.Cluster
	kvs     []*raft.KV
}

// kv returns a routable handle to the shard (leader resolved per call).
func (s *Shard) kv() *raft.KV {
	// Any replica's KV routes through the group's cluster router.
	return s.kvs[0]
}

// DB is the sharded, transactional database.
type DB struct {
	mu     sync.Mutex
	net    *raft.Network
	shards []*Shard
	nextTx atomic.Int64

	keyMu  sync.Mutex
	keyLks map[string]*sync.Mutex

	pendMu  sync.Mutex
	pending map[int64][]int64 // txn id -> shards with possible in-doubt state
}

// New brings up a sharded cluster: shards × replicas Raft nodes on one
// in-memory network. Node IDs are shard*replicas+replica.
func New(shards, replicas int) *DB {
	net := raft.NewNetwork()
	db := &DB{
		net:     net,
		keyLks:  map[string]*sync.Mutex{},
		pending: map[int64][]int64{},
	}
	for g := 0; g < shards; g++ {
		s := &Shard{index: g, cluster: raft.NewCluster()}
		for r := 0; r < replicas; r++ {
			s.ids = append(s.ids, raft.NodeID(g*replicas+r))
		}
		for r := 0; r < replicas; r++ {
			id := s.ids[r]
			st := raft.NewStorage()
			ch := make(chan raft.ApplyMsg, 2048)
			n := raft.Start(id, s.ids, st, net, ch)
			net.Register(n)
			s.stores = append(s.stores, st)
			s.chans = append(s.chans, ch)
			s.nodes = append(s.nodes, n)
			s.kvs = append(s.kvs, raft.NewKV(n, ch, s.cluster))
		}
		db.shards = append(db.shards, s)
	}
	return db
}

// Close stops every node and KV service.
func (db *DB) Close() {
	for _, s := range db.shards {
		for _, kv := range s.kvs {
			kv.Close()
		}
		for _, n := range s.nodes {
			n.Stop()
		}
	}
}

// ShardFor returns the shard index owning a key (FNV-1a hash).
func (db *DB) ShardFor(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(len(db.shards)))
}

// Put writes one key through its shard's Raft group (blocks until committed).
func (db *DB) Put(k, v string) error {
	return db.shards[db.ShardFor(k)].kv().Put(k, v)
}

// Get reads one key through its shard's log (linearizable).
func (db *DB) Get(k string) (string, bool, error) {
	return db.shards[db.ShardFor(k)].kv().Get(k)
}

// Key locks: coordinator-side per-key mutexes taken in sorted key order for
// the prepare→commit window, so concurrent txns on shared keys serialize
// identically on every shard.

func (db *DB) lockKeys(keys []string) {
	db.keyMu.Lock()
	mus := make([]*sync.Mutex, 0, len(keys))
	for _, k := range keys {
		m := db.keyLks[k]
		if m == nil {
			m = &sync.Mutex{}
			db.keyLks[k] = m
		}
		mus = append(mus, m)
	}
	db.keyMu.Unlock()
	for _, m := range mus {
		m.Lock()
	}
}

func (db *DB) unlockKeys(keys []string) {
	db.keyMu.Lock()
	mus := make([]*sync.Mutex, 0, len(keys))
	for _, k := range keys {
		mus = append(mus, db.keyLks[k])
	}
	db.keyMu.Unlock()
	for i := len(mus) - 1; i >= 0; i-- {
		mus[i].Unlock()
	}
}

// markPending records a txn that may be in-doubt (interrupted phase 2).
func (db *DB) markPending(id int64, shards []int64) {
	db.pendMu.Lock()
	defer db.pendMu.Unlock()
	db.pending[id] = shards
}

// drainPending resolves every recorded in-doubt txn before a new commit
// touches the keyspace — a recovery replay must never overwrite a newer
// committed value.
func (db *DB) drainPending() {
	db.pendMu.Lock()
	ids := make([]int64, 0, len(db.pending))
	shardSets := map[int64][]int64{}
	for id, shards := range db.pending {
		ids = append(ids, id)
		shardSets[id] = shards
	}
	db.pendMu.Unlock()
	for _, id := range ids {
		if err := db.ResolveInDoubt(id, shardSets[id]); err == nil {
			db.pendMu.Lock()
			delete(db.pending, id)
			db.pendMu.Unlock()
		}
	}
}

// Fault injection surface.

// Partition splits the network into non-communicating groups.
func (db *DB) Partition(groups ...[]raft.NodeID) { db.net.SetGroups(groups...) }

// Heal removes any partition.
func (db *DB) Heal() { db.net.Heal() }

// SetLatency injects uniform RPC delay on every link.
func (db *DB) SetLatency(d time.Duration) { db.net.SetLatency(d) }

// Kill stops one replica (simulates kill -9; durable state survives).
func (db *DB) Kill(shard, replica int) { db.shards[shard].nodes[replica].Stop() }

// Restart brings a killed replica back with its durable state.
func (db *DB) Restart(shard, replica int) { db.shards[shard].nodes[replica].Restart() }

// NodeIDs returns all node ids (for partition specifications).
func (db *DB) NodeIDs() []raft.NodeID {
	var ids []raft.NodeID
	for _, s := range db.shards {
		ids = append(ids, s.ids...)
	}
	return ids
}
