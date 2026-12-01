# Distributed Queries & Failure Testing (Phase 2.6)

Cross-shard transactions, hash sharding, and Jepsen-style fault testing on
top of the Phase 2.5 Raft layer. ~700 lines of Go in `internal/distributed`,
standard library only.

## Sharding (2.6.2)

- Keyspace split into N shards by **FNV-1a hash** (`DB.ShardFor`); each
  shard is an independent Raft group of R replicas (test config: 2×3 = 6
  Raft nodes on one in-memory network — `raft.Network` keys nodes by ID, so
  groups coexist without collision).
- Single-key ops route straight to the owning shard's leader; reads are
  linearizable (log-appended, §8 of the Raft paper).
- Range sharding + rebalancing (consistent hashing, shard splits) are v2
  work; fixed hash sharding keeps the commit protocol the interesting part.

## Distributed transactions: 2PC, presumed abort (2.6.1)

Per txn T (see `txn.go` — the doc comment is the spec):

1. **Prepare**: every participating shard durably records `~t<T>.<shard>.p`
   whose payload is that shard's intended writes — the prepare record is
   write-ahead, so crash recovery needs no other source.
2. **Decision**: the coordinator (shard 0) records `~c<T>` = commit|abort
   *before* phase 2 — the write-ahead decision recovery replays.
3. **Commit**: each shard applies, in **one atomic Raft batch**, its data
   writes + status `c` + prepare-marker delete. One log entry = per-shard
   atomicity is free; no shard ever holds uncommitted effects, so abort
   needs no undo pass.
4. **Recovery** (`ResolveInDoubt`): a shard still holding a prepare marker
   replays the coordinator's decision; **missing decision ⇒ abort**
   (presumed abort). Idempotent: safe to re-run after any crash.

### Why plain 2PC is not enough — and what we added

The Jepsen test caught a real anomaly before the fix: two concurrent txns
writing the same keys can apply in *different orders on different shards*
(shard 0: T1→T3, shard 1: T3→T1), so the two keys permanently disagree.
Plain 2PC has no concurrency control. Fixes:

- **Per-key coordinator locks** taken in sorted key order (deadlock-free)
  for the whole prepare→commit window; released only after every shard
  reached a durable outcome — an interrupted phase 2 self-resolves from the
  durable decision before its locks drop.
- **Pending registry**: new commits drain in-doubt txns first, so a recovery
  replay can never overwrite a newer committed value (no stale-writeback).

## Fault injection (2.6.3)

`raft.Network` + `DB` expose the levers; the nemesis uses all of them:

| Fault | Mechanism | Observed behavior |
|---|---|---|
| Node kill | `Node.Stop()` (models `kill -9`; durable `Storage` survives) | shard quorum keeps serving; killed leader's group re-elects |
| Node restart | `Node.Restart()` | returning replica catches up from its log |
| Network partition | `DB.Partition(groups...)` | each shard keeps its own quorum; **cross-shard txns go in-doubt**, resolve after heal |
| Network latency | `DB.SetLatency(d)` | uniform RPC delay; correctness unaffected |
| Disk full | not simulated | needs a real filesystem; the LSM/WAL fsync path is covered in STORAGE.md §2.2 |

## Consistency verification (2.6.4–2.6.5)

`TestJepsenNemesis` — 2 shards × 3 replicas, 4 workers × 8 atomic
two-shard txns while a nemesis fires a random fault every ~150 ms
(partition flip / random-kill / heal+restart-all):

1. **Atomicity audit**: both audit keys (one per shard, written with a
   unique value per txn) must end at the *same* txn's value. Any partial
   phase-2 leak makes them disagree — 6 of 20 pre-fix runs failed exactly
   this way (`shards disagree — partial commit leaked`), 0 of 20 after.
2. **Presumed-abort check**: every failed txn is pushed through
   `ResolveInDoubt`; a txn whose decision never became durable must leave no
   visible data (`TestInDoubtPresumedAbort`).
3. **Linearizability**: a single-register put/get history recorded during
   the storm (raft.History + Wing–Gong DFS) must be linearizable — failed
   ops may not take visible effect.
4. **Failover-through-commit**: killing a shard leader mid-protocol must
   not lose the txn; phase retries ride the election and interrupted shards
   self-resolve (`TestTwoPCFailoverDuringCommit`).

Stability: Jepsen + failover tests pass 20/20 consecutive runs; full repo
`go test -race ./...` green.

### Consistency argument (proof sketch)

- **Per-shard**: every state transition is one committed Raft entry;
  committed entries are prefix-consistent across the group (log matching +
  §5.4.2 commit rule), so all replicas of a shard apply identical batches.
- **Cross-shard**: a txn's visible effects are exactly its phase-2 batches,
  which exist only after a durable coordinator decision; recovery derives
  every shard's final state from (prepare payload, decision) alone, so all
  shards converge to the same outcome. Per-key locks (sorted order) force
  conflicting txns to serialize the same way on every shard; the pending
  registry orders recovery replays before later commits.
- **Client safety**: reads and writes serialize through committed log order
  per shard; the KV result map checks the append-time term, so a
  lost-leadership entry can never surface a stale result.
- Residual gaps (documented, deliberate): reads are not snapshot-isolated
  across shards (single-node isolation is the SQL layer's MVCC), the
  coordinator is fixed at shard 0, and no clock/lease reads.

## References

- Gray (1978), *Notes on Database Operating Systems* (two-phase commit)
- Bernstein, Hadzilacos & Goodman (1987), *Concurrency Control and Recovery
  in Database Systems* (presumed abort)
- Jepsen.io — nemesis methodology, "everything bad is good for you"
- Kleppmann, *Designing Data-Intensive Applications* ch. 7, 9
- Ongaro & Ousterhout (2014), *Raft* (§8 reads)
