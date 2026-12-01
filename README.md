# distributed-sql-db

A from-scratch distributed SQL database, built flagship-style in phases.

## Status

| Phase | Scope | State |
|---|---|---|
| 2.1 | LSM storage engine (memtable, SSTable, bloom, background leveled compaction, lock-free reads, **range scans**, optional block compression, benchmark) | **done** |
| 2.2 | WAL + crash recovery: CRC records, group commit (4.0 records/fsync), kill-9 zero-loss proof | **done** (see docs/WAL.md) |
| 2.3 | MVCC + transactions (version chains, snapshot/serializable isolation, GC, conflict detection) | **done** (see docs/MVCC.md) |
| 2.4 | SQL layer: parser → planner → executor (SELECT/JOIN/GROUP BY/HAVING/ORDER BY/LIMIT, EXPLAIN) | **done** (see docs/SQL.md) |
| 3 | **Secondary indexes** (CREATE/DROP/UNIQUE, order-preserving encoding) + **cost-based planner** (TableStats/NDV selectivity, PointGet / IndexScan / SeqScan choice) + TPC-B benchmark (6.8 ms → 126 µs/txn) | **done** (see docs/SQL.md, ADR-0006) |
| 3.1 | **Composite indexes** (leftmost-prefix planning, tuple encoding), **LEFT/RIGHT JOIN**, `INSERT … SELECT`, **incremental stats maintenance** (TPC-B indexed: 2.47 ms → 48 µs/op, 52×) | **done** (see docs/SQL.md, ADR-0008) |
| 3.2 | **Subqueries** (scalar / `[NOT] IN` / `[NOT] EXISTS`, plan-time folding per Neumann–Kemper), **FULL OUTER JOIN**, **indexed UPDATE/DELETE**, `ANALYZE` | **done** (see docs/SQL.md, ADR-0009) |
| 2.5 | Raft consensus: election, replication, snapshots, 3-node KV, partition/kill tests, linearizability checker + **Pre-Vote (\u00a79.6), CheckQuorum, ReadIndex + leader-lease reads (\u00a76.4)** | **done** (see docs/RAFT.md, ADR-0007) |
| 2.6 | Distributed: hash sharding over Raft groups, 2PC (presumed abort), fault injection, Jepsen-style nemesis test | **done** (see docs/DISTRIBUTED.md) |
| 2.7 | ARCHITECTURE.md, 5 ADRs, 2 blog posts, benchmark + fault-test reports | **done** (talk/slides deferred) |

## Layout

```
internal/skiplist   memtable: concurrent ordered skip list
internal/bloom      per-SSTable bloom filters
internal/sstable    immutable sorted on-disk table format
internal/wal        write-ahead log: CRC'd records, torn-tail recovery
internal/lsm        engine: Put/Get/Delete, flush, leveled compaction
internal/mvcc       version chains, snapshot/serializable isolation, GC
internal/sql        lexer, parser, planner, Volcano executor, EXPLAIN,
                    secondary + composite indexes, outer joins,
                    incremental table stats + cost-based access paths
internal/raft       Raft consensus (pre-vote, check-quorum,
                    ReadIndex + leader-lease reads), in-memory
                    fault-injection network, linearizable KV
internal/distributed  hash sharding, 2PC transactions, Jepsen-style nemesis tests
cmd/dbench          benchmark CLI
docs/adr/           architecture decision records (0001\u20130009)
STORAGE.md          storage engine design + benchmark report
docs/SQL.md         SQL layer design + semantics + indexes + TPC-B report
docs/RAFT.md        Raft design + partition/kill/linearizability test report
                    (+ pre-vote / ReadIndex hardening)
docs/DISTRIBUTED.md sharding + 2PC design, fault-injection & consistency report
docs/WAL.md         WAL design + crash-recovery test report
ARCHITECTURE.md     layer map, data flow, guarantees
docs/blog/          write-ups: building it + Raft from scratch
MVCC.md             MVCC + isolation docs
```

## Quick start

```bash
go test ./... -race          # unit + integration + kill-9 crash tests
go test ./internal/lsm -bench . -benchtime 2s -run '^$'
go run ./cmd/dbench -dir /tmp/dbench-data -keys 50000
```

Crash-recovery proof (child process writes fsync'd records and SIGKILLs
itself; parent verifies zero data loss):

```bash
go test ./internal/lsm -run 'TestKill9' -v
```

Raft partition / kill / linearizability tests:

```bash
go test ./internal/raft -race -v
```

## References

- O'Neil et al. (1996), *The Log-Structured Merge-Tree (LSM-Tree)*
- Petrov, *Database Internals* (LSM vs B-tree, WAL)
- LevelDB design doc, RocksDB wiki
- Mohan et al. (1992), *ARIES*
- Ongaro & Ousterhout (2014), *Raft*
