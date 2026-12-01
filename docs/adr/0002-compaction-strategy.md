# ADR-0002: Compaction strategy — leveled vs tiered

Status: Accepted
Date: 2026-02-13
Phase: 2.1.4

## Context

The LSM engine accumulates immutable SSTables. Without a merge policy, reads
degenerate to scanning every table and space amplification grows without
bound. Two canonical strategies exist:

- **Tiered (size-tiered)**: merge full runs of similarly-sized tables into
  bigger runs; each level holds overlapping tables. Cheap writes, high read
  amplification, high space amplification.
- **Leveled**: each level ≥ 1 holds **non-overlapping** tables; a file is
  merged into the next level when the level exceeds its target size. Bounded
  read amplification (≤ 1 table per level per lookup), higher write
  amplification.

## Decision

Implement the **leveled** strategy (LevelDB/RocksDB-style), with these
parameters: 7 levels, L0 trigger = 4 files, L1 target 4 MiB, level
multiplier 10×, output files split at 8 MiB.

## Rationale

1. **Point-read predictability.** Our first SQL layer (Phase 2.4) will issue
   many point lookups (index probes). Leveled bounds the number of tables
   consulted per key to at most one per level (≤ 7); tiered offers no such
   bound.
2. **Tombstone and MVCC GC.** Phase 2.3 adds multi-version data with old
   versions needing collection. Leveled compaction merges each key's versions
   deterministically as data migrates down, giving a predictable GC path
   (bottommost drop of tombstones; later, bottommost drop of versions below
   the low-water mark).
3. **Operational precedent.** LevelDB and RocksDB validate leveled in
   production; tuning literature (target-size ratios, trigger counts) is
   available.

## Implementation notes

- L0 → L1 merges all L0 files (they overlap by construction) with every
  overlapping L1 file.
- L≥1 → next level uses a round-robin compaction pointer to spread rewrite
  pressure across files instead of always re-rewriting the first key range.
- Selection is score-based: `score = levelBytes / levelTarget`, worst score ≥ 1 wins.
- Merge is a k-way heap ordered by (key asc, seq desc); duplicate keys keep
  the newest version; tombstones survive until the bottommost level.
- Outputs are written to `.tmp`, fsync'd, atomically renamed, then inputs are
  deleted — a crash leaves orphan tables that reads ignore by
  max-sequence-wins and that later compactions reclaim.

## Trade-offs accepted

- Write amplification: measured ~2× per overwrite round at current level
  sizes (703 ms CPU for 103 MiB rewritten; see STORAGE.md). Mitigations when
  needed: larger base level, larger L0 trigger, or lazy tiered for L0.
- Compaction runs on a background goroutine with LevelDB-style backpressure:
  writers block on a condition variable once L0 reaches 2× its compaction
  trigger (see `throttle()` in `internal/lsm/db.go`), so compaction never
  holds the write lock but cannot drown the engine in L0 files either.
- A MANIFEST file recording (level, file) edits atomically will replace
  filename-encoded levels when crash windows become unacceptable.

## Alternatives considered

- **Tiered**: rejected for read amplification and unbounded space spikes;
  revisit only if the workload becomes pure-ingest (write-once, compact
  never read).
- **FIFO/TTL**: rejected — general-purpose OLTP semantics required.
- **No compaction (lazy only)**: rejected — read and space amplification
  grow without bound under update churn, which our own benchmark
  (`BenchmarkDBOverwriteChurn`) demonstrates.

## References

- O'Neil et al., *The Log-Structured Merge-Tree*, 1996 (leveled original).
- LevelDB design doc — version sets, compaction pointers.
- RocksDB wiki — Leveled Compaction, Universal Compaction comparison.
- Mathieu, Rajaraman, et al. — *What is a good level-size sequence for
  leveled LSM?* (tuning guidance).
