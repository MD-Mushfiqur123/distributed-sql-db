# Raft from scratch: the bug report is the education

*Flagship ২ — part 2: consensus, partitions, and the checker that keeps you honest.*

Part 1 built the database. This part makes it survive the death of its own
machines: Raft consensus, implemented from the paper, plus the testing
machinery that proves it works — partition tests, kill tests, and a
linearizability checker.

## The algorithm is easy. The paper's section numbers are the API

Raft decomposes into: leader election (terms, votes, randomized timeouts),
log replication (AppendEntries with prev-index/term checks), and five safety
properties. What made it click: implementing each safety property as its own
test. Election restriction → one test. Log matching → one test. The §5.4.2
commit rule (an entry commits only when a majority stores it *and* its term
matches the current term) → the partition test.

## Bugs I found in my own Raft

1. **`_, lastIdx := store.lastInfo()`** — reading the *term* into the
   *index* variable. Every append reused Index=2; followers happily
   accepted garbage. Type systems can't save you from your own eyes.
2. **The invisible stale leader.** During a partition, a minority leader
   keeps believing it leads — it hears nothing, so nothing tells it to step
   down. My client router picked a random self-declared leader; half the
   writes hit the zombie and burned their timeouts. Fix: route to the
   highest-term self-declared leader. After a majority elects a new leader,
   its term always wins.
3. **Single-node commit.** A one-node cluster commits nothing if you only
   advance the commit index when a *majority of peers* acknowledges — the
   leader itself must count.
4. **The restart data race.** `Restart` spawns fresh goroutines that close
   over `n.stopCh`; Stop races with the old ones. Capture the channel
   locally.

Each bug was found by a test, which is the actual point: the partition test
pins a write to the isolated leader and asserts it *cannot* commit; the kill
test SIGKILLs the leader and requires a different node to win; the snapshot
test starves a follower and demands InstallSnapshot.

## The checker that argues with you

"Tests pass" means little for concurrent systems. The real judge is a
**linearizability checker**: record every operation's invocation and
response in wall-clock order, then ask whether there EXISTS an ordering of
the operations where each op takes effect between its invocation and
response, and every read sees the latest preceding write. I implemented the
Wing–Gong DFS (the technique behind Jepsen's Knossos).

It immediately rejected my history — and both times, the checker was right:

1. **Stale flags across backtracking.** My `invoked` set survived
   backtracking, letting an op "linearize" before it was even invoked — a
   violation of real-time order the checker happily accepted. Fixed by
   deriving the invocation set from the event order (never mutated).
2. **The unseeded pre-history.** Values written before the recorded history
   began looked like reads from nowhere. `History.Init(seed)` fixed it.

Then it caught my KV layer's stale-result hazard: a leader that loses an
election can have its uncommitted entries overwritten — a client waiting on
such a result would see the wrong value. The fix is the term check: a result
is trusted only if the entry's term still matches. That single condition is
§5.4.2 doing client-facing work.

## The storm test

The final exam: 6 Raft nodes across 2 shards, 4 workers doing concurrent
transactions, and a nemesis goroutine that every 150 ms flips a partition,
kills a random node, or heals everything — while the workers keep writing.

The nemesis found a bug that unit tests never touched: **plain 2PC lets two
concurrent transactions serialize differently on different shards**, leaving
permanently disagreeing keys. The fix took real distributed-systems
thinking: per-key locks in sorted order held through full resolution, plus
an in-doubt registry so recovery replays can never overwrite newer commits.
After the fix: 20/20 storm runs clean, and the register history stays
linearizable throughout.

## What I'd tell past me

- Randomize the election timeout. Every flaky election was a fixed timeout.
- Commit rules exist because of split-brain, not bureaucracy.
- A checker that can reject your correct history is more valuable than ten
  tests that always pass.
- The paper's §5.4.2 and §8 are not suggestions.

The code is ~9,000 lines of Go, no dependencies, all tests under
`go test -race ./...`.
