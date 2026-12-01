package distributed

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/vibe/distributed-sql-db/internal/raft"
)

// Txn is a cross-shard transaction: buffered writes committed by two-phase
// commit (presumed abort, Gray 1978; Bernstein, Hadzilacos & Goodman 1987).
//
// Protocol per txn T:
//
//	Phase 1 (prepare):  every participating shard durably records
//	                    "~t<T>.<shard>.p" whose payload is the shard's
//	                    intended data writes (write-ahead: recovery needs
//	                    nothing else).
//	Decision:           the coordinator shard records "~c<T>" =
//	                    commit|abort BEFORE phase 2.
//	Phase 2 (commit):   each shard applies, in ONE atomic Raft batch, its
//	                    data writes + status "c" + prepare-marker delete.
//	Abort:              status "a" only; no data was ever applied.
//
// Concurrency control: 2PC alone lets two concurrent txns serialize
// differently on different shards (wounding the read); the coordinator
// therefore takes per-key locks in sorted order for the whole
// prepare→commit window and releases them only after every shard reached a
// durable outcome — an interrupted phase 2 self-resolves from the decision
// record before its locks drop. Later txns additionally drain the pending
// (in-doubt) registry first, so a recovery replay can never overwrite a
// newer committed value (no stale-writeback anomaly).
type Txn struct {
	mu     sync.Mutex
	db     *DB
	id     int64
	writes map[string]string
	done   bool
}

// NewTxn opens a transaction on db.
func (db *DB) NewTxn() *Txn {
	return &Txn{db: db, id: db.nextTx.Add(1), writes: map[string]string{}}
}

// Set buffers a write (applied to real keys only at commit).
func (t *Txn) Set(k, v string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.writes[k] = v
}

// Get reads committed data; a key buffered in this txn returns its own
// buffered value. Reads are not snapshot-isolated across shards — the SQL
// layer's MVCC owns single-node isolation; this is the commit path only.
func (t *Txn) Get(k string) (string, bool, error) {
	t.mu.Lock()
	if v, ok := t.writes[k]; ok {
		t.mu.Unlock()
		return v, true, nil
	}
	t.mu.Unlock()
	return t.db.Get(k)
}

func prepKey(id, shard int64) string { return fmt.Sprintf("~t%d.%d.p", id, shard) }
func statKey(id, shard int64) string { return fmt.Sprintf("~t%d.%d.s", id, shard) }
func coordKey(id int64) string       { return fmt.Sprintf("~c%d", id) }

func groupByShard(db *DB, writes map[string]string) map[int64]map[string]string {
	m := map[int64]map[string]string{}
	for k, v := range writes {
		sh := int64(db.ShardFor(k))
		if m[sh] == nil {
			m[sh] = map[string]string{}
		}
		m[sh][k] = v
	}
	return m
}

// Commit runs the full protocol: locks, drain pending, prepare, decision,
// phase 2, self-recovery on interruption.
func (t *Txn) Commit() error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return fmt.Errorf("distributed: txn already finalized")
	}
	t.mu.Unlock()

	writes := make(map[string]string, len(t.writes))
	t.mu.Lock()
	for k, v := range t.writes {
		writes[k] = v
	}
	t.mu.Unlock()
	t.done = true

	keys := make([]string, 0, len(writes))
	for k := range writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	t.db.lockKeys(keys)
	defer t.db.unlockKeys(keys)

	byShard := groupByShard(t.db, writes)
	if len(byShard) == 0 {
		return nil
	}

	t.db.drainPending()

	if err := t.prepareLocked(byShard); err != nil {
		return err
	}

	// Decision: durable on the coordinator shard before phase 2.
	if err := retryUntil(10*time.Second, func() error {
		return t.db.shards[0].kv().Put(coordKey(t.id), "commit")
	}); err != nil {
		// No data applied anywhere; recovery will presumed-abort it.
		t.db.markPending(t.id, shardsOf(byShard))
		return fmt.Errorf("distributed: decision record: %w", err)
	}

	// Phase 2: commit each shard — data writes + status + unprepare in one
	// atomic batch.
	var failed []int64
	for sh := range byShard {
		if err := t.commitShard(sh); err != nil {
			failed = append(failed, sh)
		}
	}
	if len(failed) > 0 {
		// In-doubt with a durable commit decision: finish the interrupted
		// shards ourselves before the key locks drop.
		if err := t.db.resolveShards(t.id, byShard, failed); err != nil {
			t.db.markPending(t.id, shardsOf(byShard))
			return fmt.Errorf("distributed: commit shards %v: %w", failed, err)
		}
		return fmt.Errorf("distributed: commit completed via recovery on shards %v", failed)
	}
	return nil
}

// Prepare is phase 1 only: durably write the per-shard prepare payload
// without recording a decision. Exposed so tests can construct in-doubt
// states; a real client just calls Commit.
func (t *Txn) Prepare() error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return fmt.Errorf("distributed: txn already finalized")
	}
	writes := make(map[string]string, len(t.writes))
	for k, v := range t.writes {
		writes[k] = v
	}
	t.mu.Unlock()

	keys := make([]string, 0, len(writes))
	for k := range writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	t.db.lockKeys(keys)
	defer t.db.unlockKeys(keys)
	t.db.drainPending()
	return t.prepareLocked(groupByShard(t.db, writes))
}

func (t *Txn) prepareLocked(byShard map[int64]map[string]string) error {
	for sh, shWrites := range byShard {
		payload, err := json.Marshal(shWrites)
		if err != nil {
			return err
		}
		if err := retryUntil(10*time.Second, func() error {
			return t.db.shards[sh].kv().Put(prepKey(t.id, sh), string(payload))
		}); err != nil {
			return fmt.Errorf("distributed: prepare shard %d: %w", sh, err)
		}
	}
	return nil
}

func (t *Txn) commitShard(sh int64) error {
	writes := t.shardWrites(sh)
	return retryUntil(10*time.Second, func() error {
		ops := make([]raft.Command, 0, len(writes)+2)
		for k, v := range writes {
			ops = append(ops, raft.Command{Op: "put", Key: k, Value: v})
		}
		ops = append(ops,
			raft.Command{Op: "put", Key: statKey(t.id, sh), Value: "c"},
			raft.Command{Op: "del", Key: prepKey(t.id, sh)},
		)
		return t.db.shards[sh].kv().Batch(ops)
	})
}

// Abort records the abort decision (data is never applied before commit, so
// no undo pass is needed).
func (t *Txn) Abort() error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return fmt.Errorf("distributed: txn already finalized")
	}
	t.mu.Unlock()
	t.done = true
	writes := make(map[string]string, len(t.writes))
	t.mu.Lock()
	for k, v := range t.writes {
		writes[k] = v
	}
	t.mu.Unlock()
	byShard := groupByShard(t.db, writes)
	if err := retryUntil(10*time.Second, func() error {
		return t.db.shards[0].kv().Put(coordKey(t.id), "abort")
	}); err != nil {
		return fmt.Errorf("distributed: decision record: %w", err)
	}
	return t.db.resolveShards(t.id, byShard, shardsOf(byShard))
}

func (t *Txn) shardWrites(sh int64) map[string]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[string]string{}
	for k, v := range t.writes {
		if int64(t.db.ShardFor(k)) == sh {
			out[k] = v
		}
	}
	return out
}

// ResolveInDoubt finishes a txn whose phase 2 was interrupted: replays the
// coordinator's durable decision against every shard still holding a prepare
// marker. Missing decision → abort (presumed abort).
func (db *DB) ResolveInDoubt(id int64, shards []int64) error {
	decision, ok, err := db.shards[0].kv().Get(coordKey(id))
	if err != nil {
		return err
	}
	for _, sh := range shards {
		payload, hasPrep, err := db.shards[sh].kv().Get(prepKey(id, sh))
		if err != nil {
			return err
		}
		if !hasPrep {
			continue
		}
		if ok && decision == "commit" {
			var writes map[string]string
			if err := json.Unmarshal([]byte(payload), &writes); err != nil {
				return err
			}
			ops := make([]raft.Command, 0, len(writes)+2)
			for k, v := range writes {
				ops = append(ops, raft.Command{Op: "put", Key: k, Value: v})
			}
			ops = append(ops,
				raft.Command{Op: "put", Key: statKey(id, sh), Value: "c"},
				raft.Command{Op: "del", Key: prepKey(id, sh)},
			)
			if err := retryUntil(10*time.Second, func() error { return db.shards[sh].kv().Batch(ops) }); err != nil {
				return err
			}
		} else if err := retryUntil(10*time.Second, func() error {
			return db.shards[sh].kv().Batch([]raft.Command{
				{Op: "put", Key: statKey(id, sh), Value: "a"},
				{Op: "del", Key: prepKey(id, sh)},
			})
		}); err != nil {
			return err
		}
	}
	return nil
}

// resolveShards runs in-doubt recovery for id on the given shards.
func (db *DB) resolveShards(id int64, byShard map[int64]map[string]string, shards []int64) error {
	return db.ResolveInDoubt(id, shards)
}

// shardsOf lists the shard keys of a grouping.
func shardsOf(byShard map[int64]map[string]string) []int64 {
	out := make([]int64, 0, len(byShard))
	for sh := range byShard {
		out = append(out, sh)
	}
	return out
}

func retryUntil(d time.Duration, f func() error) error {
	deadline := time.Now().Add(d)
	var err error
	for {
		if err = f(); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(60 * time.Millisecond)
	}
}
