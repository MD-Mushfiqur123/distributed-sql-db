# ADR-0007: Raft robustness — Pre-Vote, CheckQuorum, ReadIndex reads

Status: accepted
Phase: 2.5 hardening (post-Phase-3 research pass)
Supersedes: none; extends ADR-0004 (Raft over Paxos)

## Context

The Phase 2.5 Raft implementation was the textbook core: §5.2 election with
§5.4.1 restriction, §5.3 replication with conflict-index backoff, §5.4.2
commit rule, §7 snapshots. Reading the full Raft paper, Ongaro's
dissertation (*Consensus: Bridging Theory and Practice*), and etcd/raft's
production hardening surfaced three gaps the paper itself warns about:

1. **Disruptive servers (dissertation §9.6).** A node partitioned from the
   majority re-runs real elections every timeout, incrementing its
   *persistent* term each time. On rejoin its stale-but-higher term forces
   the healthy leader to step down — a fully available cluster gets
   disrupted by the one node that was broken.
2. **Stale leaders keep acting like leaders.** A partitioned leader sits in
   the minority indefinitely, accumulating uncommitted entries and answering
   any client that still trusts it.
3. **Every read was a log write.** `KV.Get` appended a command to the log
   and waited for commit: one fsync-bearing log entry plus a full replication
   round trip per point read — for a workload that is read-dominated, that
   is the wrong cost model (§8 explicitly lists ReadIndex/lease as the
   optimized alternatives we had deliberately deferred).

## Decision

**1. Pre-Vote (§9.6), etcd-style.** The election timer first runs a probe
round (`PreVote` RPC, hypothetical term = currentTerm+1) that never
increments the prober's term, never persists state, and never changes role.
Receivers grant only when the probe term beats theirs, their `lastContact`
from a valid leader is older than `minElectionTO`, and the candidate's log
passes the §5.4.1 restriction. A majority of pre-grants escalates to the
real §5.2 election. Probe replies carrying a higher *real* term are adopted
via `stepDownLocked` (mandatory: that term exists in the cluster).

**2. CheckQuorum (leader stepdown), paired with pre-vote as in etcd.** The
leader records per-peer contact times from current-term AppendEntries
replies; the ticker steps it down when it has not heard from a majority
within an election timeout (one-timeout grace after election). Pre-vote
alone strictly fixes only the isolated-single-node case — a ≥2-node minority
can still mutually pre-grant — so stepdown closes the remaining hole.

**3. ReadIndex reads (§6.4).** `Node.ReadBarrier(timeout)` captures
`readIndex = commitIndex` and opens a generation-tracked barrier; every
replication round tags `AppendEntries` with the current generation, and a
current-term reply acks all barriers pending at send time. A majority of
current-term acks proves continuous leadership, so serving local state at
`applied >= readIndex` is linearizable. The KV layer tracks its own `applied`
index (the node's `lastApplied` advances when a message is *sent* to the
apply channel — using it would race ahead of the state machine). Barrier
failure falls back to the original log-based read. Deposed leaders cancel
pending barriers.

## Alternatives considered

- **Lease reads** (clock-based, zero round trip): rejected — depends on
  bounded clock skew across "machines" this in-memory transport does not
  model; ReadIndex keeps the safety argument purely quorum-based.
- **Read-from-follower**: rejected for now — adds per-follower barrier
  machinery for latency this benchmark does not need.
- **Keep log-based reads only**: rejected — one log entry per read grows the
  log, amplifies compaction, and doubles read latency for no safety gain.

## Consequences

- A follower's frozen term makes rejoin non-disruptive
  (`TestPreVoteIsolatedNodeNoDisruption`); failover gains ≤ one
  `minElectionTO` (150 ms) of grant-gating latency, within every test
  deadline.
- Reads stop writing to the log entirely (`TestReadIndexReadsSkipLog`:
  25 reads, log length byte-identical).
- A subtle test-semantics bug surfaced: `TestFailedOpsDoNotTakeEffect` had
  passed only because isolated nodes disrupted terms. A timed-out write is
  an ambiguous RPC failure and *may* commit after the heal if the old leader
  (longest log) wins the next election — legal under linearizability. The
  test now accepts "no effect" or "majority-committed" and rejects only a
  split-brain leak. This is documented in RAFT.md, not papered over.
