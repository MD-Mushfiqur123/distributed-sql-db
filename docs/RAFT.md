# Raft Consensus (Phase 2.5)

Implementation of the Raft consensus algorithm from scratch — Ongaro &
Ousterhout, "In Search of an Understandable Consensus Algorithm", USENIX ATC
2014 — plus a linearizable KV service and a Wing–Gong linearizability
checker on top. ~1,900 lines of Go, standard library only.

## Design

### Durable state (`raft.Storage`)

`currentTerm`, `votedFor`, the log, and the latest snapshot live in a
`Storage` that models a disk: it outlives a node process. `Node.Stop()` /
`Node.Restart()` simulates `kill -9` + reboot; the restarted node keeps its
term, vote, and log — nothing else. The log starts at a **sentinel entry**
(index 0), which snapshot-based compaction replaces (§7 of the paper). A
snapshot carries `LastIncludedIndex/Term` and arbitrary state-machine bytes.

### Node roles and election (§5.2)

- One goroutine per node ticks every 5 ms. Followers and candidates fire a
  randomized election timeout of 150–300 ms; leaders do not time out — they
  step down only on seeing a higher term (AppendEntries / RequestVote /
  InstallSnapshot / a replicated read).
- `startElectionLocked` bumps the term, votes for itself, and fans out
  `RequestVote` RPCs concurrently. The election restriction (§5.4.1) is
  enforced in `HandleRequestVote`: grant only if the candidate's log is at
  least as up-to-date (compare last term first, then last index).
- On winning, the leader appends a **no-op entry** so it commits entries from
  prior terms promptly (§5.4.2 footnote) and clients learn the commit point.

### Log replication (§5.3)

- Each leader runs one **replicator goroutine per follower** (10 ms loop):
  batch up to 256 entries per `AppendEntries`, carry `LeaderCommit`.
- Followers verify `PrevLogIndex/PrevLogTerm` (the log-matching property);
  on mismatch they return `ConflictIndex` (etcd-style hint) and the leader
  backs off to `min(ConflictIndex, next-1)` instead of decrementing one entry
  per round-trip.
- **Commit rule (§5.4.2)**: an entry is committed only when a majority of
  nodes store it *and* `termAt(N) == currentTerm`. This is what makes a
  minority-side write provably unable to commit.
- State-machine application goes through a single `applyCh` → `applier`
  goroutine, preserving log order and delivering `InstallSnapshot` messages
  to services whose log was compacted.

### Snapshots + log compaction (§7)

- `Storage.setSnapshot` replaces the whole log with the sentinel (full
  compaction); `setSnapshotSuffix` keeps a suffix of the log after
  `InstallSnapshot` (partial retention) per §7.
- A follower whose log falls behind `nextIndex` past the leader's snapshot
  boundary receives `HandleInstallSnapshot` instead of entries.

### Client semantics (`raft/kv.go`)

- **Writes** are appended to the Raft log, so all writes serialize through
  committed log order.
- **Reads take the ReadIndex fast path** (§6.4, below) and fall back to the
  log-based scheme (§8) when the leadership barrier fails. Earlier every
  read — including point lookups — cost one log entry, fsync pressure, and
  a full commit round trip.
- Waiters poll a per-node `results` map keyed by log index. A result is
  trusted only if `storedTerm == termAtAppendTime` — a leader that loses
  an election and has its entry overwritten can never serve a stale result
  (this closes the "timed-out client returns a value for the wrong write"
  hole).
- `Cluster.leaderKV()` routes to the self-declared leader with the **highest
  term**. During a partition two nodes may both believe they lead; the stale
  minority leader loses the comparison as soon as the majority elects a new
  leader in a higher term.

### Fault-injection transport (`raft/transport.go`)

An in-memory `Network` models the cluster: `SetGroups` splits nodes into
non-communicating partitions, `Heal` restores them, `SetLatency` adds delay,
and calls to stopped nodes return immediately with failure — the same levers
Jepsen-style tests use, at reduced fidelity.

### Pre-Vote (§9.6, Ongaro dissertation) — `startPreVoteLocked` / `HandlePreVote`

The disruptive-server problem: a node cut off from the majority runs repeated
real elections, increments its persistent `currentTerm` each time, and on
rejoin forces the healthy leader to step down (its stale-but-higher term wins
the term comparison). The fix, from §9.6 of Ongaro's dissertation and used by
etcd (`PreVote` + `CheckQuorum`):

1. When the election timer fires, the node first runs a **probe round**: it
   sends `PreVote` (hypothetical term = `currentTerm+1`) to every peer
   **without incrementing its own term, without persisting anything, and
   without changing role**.
2. A receiver grants only if (a) the probe's term beats its own, (b) it has
   **not heard from a valid leader within `minElectionTO`** (`lastContact`
   tracking — a healthy follower denies the probe), and (c) the candidate's
   log is at least as up-to-date (the same §5.4.1 restriction as real votes).
3. Only after a majority of pre-grants does `startElectionLocked` run the
   real (§5.2) election. A prober learning a higher real term in a reply
   adopts it via `stepDownLocked`.

Result: an isolated node's term stays **frozen**; rejoining cannot disturb
the majority. Note the strict improvement over the naive scheme is for the
isolated-single-node case: a minority of ≥2 mutually-granting nodes can
still escalate, which is why pre-vote ships together with CheckQuorum.

### CheckQuorum (leader stepdown) — ticker, `peerContact`

The etcd companion of pre-vote: a leader records `peerContact[p]` on every
current-term AppendEntries reply, and the ticker steps the leader down if it
has not heard from a majority within an election timeout (with a grace period
of one timeout after `becomeLeaderLocked`). A partitioned stale leader stops
acting as a leader instead of silently accumulating uncommitted entries.

### ReadIndex reads (§6.4) — `Node.ReadBarrier` / `KV.readLocal`

Previously every `Get` was a logged command: one log entry + commit round
trip per read. Now:

1. The leader captures `readIndex = commitIndex` and opens a **read barrier**
   (generation counter, in-flight map).
2. Every replication round tags its `AppendEntries` with the current barrier
   generation; a follower's reply in the leader's **current term** acks all
   barriers pending when the round was sent. A majority of current-term acks
   proves the leader is still the legitimate leader — this is precisely the
   §6.4 leadership confirmation, generation-tracked so stale in-flight acks
   from a previous incarnation never count.
3. The KV service tracks its own `applied` index in `applyLoop` (the node's
   `lastApplied` is bumped when a message is *sent* to the apply channel, so
   it cannot gate reads) and serves the read only once `applied >= readIndex`.
4. On barrier failure — lost leadership, partition, no quorum — `Get` falls
   back to the original log-based read, which re-routes to the real leader.
   Step-down (`stepDownLocked`) cancels all pending barriers so a deposed
   leader can never resolve one `ok`.

### Leader-lease reads (§6.4, "ReadIndex with leases") — `extendLeaseLocked`

When the ReadIndex heartbeat round is itself too expensive (read-heavy OLTP
where every `Get` would pay one quorum round), the leader can hold a
**time-based lease** and skip the round entirely:

1. The ticker's leader branch calls `extendLeaseLocked()` each tick. It
   sorts contact times (self counts as `now`) and sets
   `leaseUntil = contacts[⌊N/2⌋+1] + minElectionTO` — deliberately NOT the
   freshest majority.
2. `ReadBarrier` returns `readIndex = commitIndex` immediately while
   `now < leaseUntil`; otherwise it falls through to the full heartbeat
   round above.

**Why the ⌊N/2⌋+1-th contact and not the freshest majority:** a challenger
is elected only after a majority EXCLUDING this node grants — ⌈N/2⌉−1 other
nodes — and each follower's §9.6 pre-vote gate refuses a grant until
`minElectionTO` after its last contact with us. A challenger therefore
recruits the ⌈N/2⌉−1 **stalest** followers, and the earliest it can win is
(the freshest of THOSE contacts) + `minElectionTO`. Taking the freshest
majority instead would leave a window where an old leader serves reads
while a new leader already exists. (This off-by-one was a real bug during
bring-up; `TestReadIndexStaleLeaderServesNothing` pins the expired-lease
side and `TestLeaseReadsSurviveFollowerLoss` pins the active-lease side.)

**Clock assumption:** the argument needs all nodes to agree on time within
a bound. This deployment shares one in-memory clock (skew = 0); a real
cluster must bound clock skew and keep the lease period below
`minElectionTO` minus the skew bound.

## Safety properties exercised

## Safety properties exercised

| Property | Where enforced | Test |
|---|---|---|
| Election restriction | `HandleRequestVote` log comparison | `TestElectionSingleLeader`, `TestLeaderKillReElection` |
| Log matching | `PrevLogIndex/Term` check + conflict backoff | `TestReplicationAllNodes` |
| Leader completeness (§5.4.2) | commit requires `termAt(N)==currentTerm` | `TestPartitionMinorityNoProgress` |
| No split-brain writes | quorum-gated commit | `TestFailedOpsDoNotTakeEffect` |
| Disruption-free rejoin (§9.6) | PreVote probe, frozen term | `TestPreVoteIsolatedNodeNoDisruption` |
| Reads need live quorum (§6.4) | ReadBarrier majority ack in current term | `TestReadIndexStaleLeaderServesNothing` |
| Lease reads never outlive leadership (§6.4) | lease = stalest-recruitable-follower contact + minElectionTO; CheckQuorum strips the rest | `TestLeaseReadsSurviveFollowerLoss` |
| Stale leader steps down | CheckQuorum tick | `TestPartitionMinorityNoProgress` |
| State-machine safety | single ordered `applier` + index+term keyed results | `TestLinearizabilityConcurrentOps` |
| Snapshot/restore | sentinel replacement + InstallSnapshot | `TestSnapshotAndLogCompaction` |

## Test report

All tests pass with `go test -race ./internal/raft/ -count=1` (full suite
repeated 3×, plus the partition/linearizability subset 6×+ consecutively).

- **3-node demo / replication** (`TestSingleNodeCluster`,
  `TestReplicationAllNodes`): writes through the cluster router are visible
  on every node; reads go through the log.
- **Network partition** (`TestPartitionMinorityNoProgress`): the leader is
  isolated alone. A write pinned to the isolated leader times out with
  `raft: operation timed out` — it can never reach quorum (instrumented
  failure run showed the stale minority leader frozen at its old term with
  `lastIdx=8` while the majority elected a fresh leader, `commit=3→
  majority-write` committed). The majority keeps accepting writes; after
  `Heal()`, the old leader steps down, its uncommitted entries are
  overwritten, and all pre-partition data is intact.
- **Leader kill** (`TestLeaderKillReElection`): SIGKILL-style `Stop()` of the
  leader → a different node wins within the 5 s deadline, writes/reads
  continue with zero data loss, and the restarted node catches up to the new
  commit index from its durable `Storage`.
- **Snapshot + compaction** (`TestSnapshotAndLogCompaction`): a follower is
  killed mid-stream, the leader takes 60 writes and compacts its log
  (`firstIndex > 1`), the follower restarts behind the snapshot point and
  catches up via `InstallSnapshot`; old data reads back correctly.
- **Linearizability** (`TestLinearizabilityConcurrentOps`): 4 workers × 12
  concurrent puts/gets through the routed cluster; the completed history is
  checked by the Wing–Gong DFS. During debugging this exposed two checker
  bugs (both fixed and covered by `lincheck_test.go`):
  1. a stale `invoked` flag surviving backtracking let an op linearize
     before its invocation (false accept of an impossible ordering), and
  2. the pre-history state (`x=init`) was not seeded, so legal reads of the
     seed value looked like violations.
- **Pre-Vote isolation** (`TestPreVoteIsolatedNodeNoDisruption`): a follower
  is partitioned off for ~4-8 election timeouts, then the cluster heals.
  Asserted: the isolated node's term is **frozen** (was the exact failure
  mode before pre-vote — it would have climbed one term per election
  timeout), the leader's term never moved, the majority kept committing, and
  the rejoining node caught up without forcing any election.
- **ReadIndex log bypass** (`TestReadIndexReadsSkipLog`): 25 reads after a
  write leave the leader's log length and commit index **byte-identical** —
  reads no longer append entries (previously each read was a log command).
- **Lease reads under follower loss** (`TestLeaseReadsSurviveFollowerLoss`):
  the lease becomes active after election and reads succeed with zero
  heartbeat rounds; cutting the leader off from BOTH followers lapses the
  lease (≤ `minElectionTO`), CheckQuorum steps the leader down (~2
  election timeouts), the deposed leader confirms no read barrier, and the
  surviving pair keeps serving the committed value through cluster routing.
  Healing restores full reads. The stale-leader test above was updated for
  the lease window: it waits for `LeaseActive()` to go false (≤150 ms)
  before asserting the barrier fails — within the lease window the fast
  path serving a read is by design, not split-brain.
- **Unconfirmed writes** (`TestFailedOpsDoNotTakeEffect`): a write pinned to
  an isolated leader never becomes visible after healing; the pre-partition
  value is still read. *Semantics note found during this phase:* with
  pre-vote, a timed-out write is an ambiguous RPC failure — it may commit
  legitimately after the heal if the old leader (whose log is longest) wins
  the next election. The test now accepts either "no effect" or "fully
  majority-replicated + committed", and rejects only a split-brain leak
  (visible without majority commit). Before pre-vote this test passed only
  by accident: the isolated node's disruptive term bumps happened to
  guarantee the old leader lost every post-heal election.

## Limitations (deliberate)

- Single `Node` mutex serializes RPC handling; per-node goroutines
  (ticker/replicator/applier) keep the critical sections short.
- Leader-lease reads assume one shared clock (skew = 0); a real cluster
  needs bounded-skew clocks and a lease period below `minElectionTO`.
- Membership changes (§6) are not implemented.
- The transport is in-memory; real TCP/TLS transport arrives with Phase 2.6.

## References

- Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus
  Algorithm* (section numbers above refer to this paper)
- raft.github.io — spec + visualization
- Lamport, *Paxos Made Simple* (comparison; see ADR-0004)
- Ongaro, *Consensus: Bridging Theory and Practice* (dissertation) — §9.6
  pre-vote, §6.4 read-only requests
- etcd/raft — conflict-index backoff, PreVote+CheckQuorum pairing provenance
