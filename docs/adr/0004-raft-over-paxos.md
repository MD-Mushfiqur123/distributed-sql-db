# ADR-0004: Raft over Paxos for replication

Status: accepted (Phase 2.5)

## Context

The replication layer needs a consensus algorithm for the RAFT.md stack:
leader election, log replication, and membership state across 3+ nodes.
Candidates: Raft, Multi-Paxos.

## Decision

Implement Raft.

## Rationale

- **Understandability**: Raft decomposes consensus into leader election,
  log replication, and safety — each independently testable (our suite maps
  one test per safety property). Paxos's symmetric single-decree protocol
  must be extended (Multi-Paxos) with unspecified details — leader election,
  log back-filling, no-op entries — which is exactly where implementations
  diverge and break.
- **Strong leader**: all writes flow through one leader, so client routing
  is trivial (`highest-term self-declared leader`) and reads serialize
  through log order. Multi-Paxos allows more freedom we do not need.
- **Term-indexed log**: the §5.4.2 commit rule (`termAt(N) == currentTerm`
  + majority) gives leader completeness without the extra coordination
  Paxos needs to keep a log suffix consistent.
- **Ecosystem precedent**: etcd, TiKV, CockroachDB, and Consul all chose
  Raft for the same reasons.

## Consequences

- Committed to a single-leader availability model: a minority partition
  cannot make progress until the majority elects a leader.
- Membership changes (§6) and leader-lease reads remain unimplemented;
  both are well-trodden extensions of this design.
- Paxos knowledge still pays off for the 2PC/consensus comparison in
  Phase 2.6 (see DISTRIBUTED.md).
