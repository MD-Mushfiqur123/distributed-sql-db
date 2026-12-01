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

- Every operation — **including reads** — is appended to the Raft log, so all
  operations serialize through committed log order. This is the simplest
  linearizable read scheme (§8); ReadIndex/lease reads are the optimized
  alternatives, deliberately not taken here.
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

## Safety properties exercised

| Property | Where enforced | Test |
|---|---|---|
| Election restriction | `HandleRequestVote` log comparison | `TestElectionSingleLeader`, `TestLeaderKillReElection` |
| Log matching | `PrevLogIndex/Term` check + conflict backoff | `TestReplicationAllNodes` |
| Leader completeness (§5.4.2) | commit requires `termAt(N)==currentTerm` | `TestPartitionMinorityNoProgress` |
| No split-brain writes | quorum-gated commit | `TestFailedOpsDoNotTakeEffect` |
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
- **Unconfirmed writes** (`TestFailedOpsDoNotTakeEffect`): a write pinned to
  an isolated leader never becomes visible after healing; the pre-partition
  value is still read.

## Limitations (deliberate)

- Single `Node` mutex serializes RPC handling; per-node goroutines
  (ticker/replicator/applier) keep the critical sections short.
- Reads via log append cost one round-trip + disk write per read;
  ReadIndex/lease reads are future work.
- Membership changes (§6), pre-vote, and leader-lease are not implemented.
- The transport is in-memory; real TCP/TLS transport arrives with Phase 2.6.

## References

- Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus
  Algorithm* (section numbers above refer to this paper)
- raft.github.io — spec + visualization
- Lamport, *Paxos Made Simple* (comparison; see ADR-0004)
- etcd/raft — conflict-index backoff provenance
