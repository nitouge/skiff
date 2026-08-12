# Changelog

All notable changes to this project will be documented in this file.

The format is based on Keep a Changelog (https://keepachangelog.com/en/1.1.0/).
This project uses milestone-based versioning during development; semantic version tags
will be introduced when the first stable release is cut.

---

## [Unreleased]

### Added
- SkiffCli interactive REPL client (skiff-client module)
- SkiffClientDemo programmatic usage examples
- Detailed docs: CALL-GRAPH, CLIENT-API, CLUSTER-RPC, RAFTCORE-MAP,
  STATE-OWNERSHIP, TROUBLESHOOTING, WIRE-PROTOCOL, SIM-MODE
- Named thread pools for scheduler, rpc-executor, and Netty event loops

### Changed
- RaftTiming values extracted to *.properties config files; all timing
  parameters now configurable without recompile

---

## [Post-Audit Hardening] - 2026-07-09

### Added
- Admin HTTP server (AdminServer): lightweight com.sun.net.httpserver
  endpoints /leader, /status, /healthz, /metrics on a configurable
  port; no external dependencies

### Changed
- Session dedup table: deterministic index-based GC (KvStateMachine):
  session value now stores lastUsedIndex; entries inactive for
  SESSION_TTL_INDICES (100,000 log indices) are swept every
  SESSION_GC_INTERVAL (1,024 applies). GC decision is fully deterministic
  (no wall clock, no randomness) so all replicas converge identically.
  Closes audit finding #12/#14.
- SkiffClient.clientId now includes a per-instance nonce to prevent
  accidental dedup collisions after client restart
- exceptionCaught in NettyRaftServer and NettyRaftTransport now logs
  WARN/DEBUG before closing the connection; partially closes audit finding #9
- RaftTiming fields promoted to configurable properties

---

## [M18 + Production Audit] - 2026-06-27

### Added
- Runtime membership change wired end-to-end over real Netty (M18):
  endpoint directory propagated with CONFIG entries, transport peer table
  updated dynamically, join-mode startup, RESP admin commands
  ADDNODE <id> <host> <port>, REMOVENODE <id>, MEMBERS
- MembershipChangeClusterIT: end-to-end IT over real Netty + LSM:
  cold-start 3-node cluster, ADDNODE n4, transfer leadership to n4,
  linear-consistent reads, REMOVENODE original leader
- SimIncrTortureM18Test: non-idempotent INCR retry correctness now
  covered by linearizability checker
- LinearizabilityChecker pluggable Model SPI + counterModel
- Recovery regression test SnapshotBoundaryRecoveryTest
- RespRequestDecoderTest (line-length DoS regression)
- RespEncoderResp3Test#errorAndSimpleWithEmbeddedCrlfAreSanitized

### Fixed
- R0 HIGH: lastApplied could be lower than snapshot boundary on restart
  when the boundary entry was a NOOP or CONFIG (not a DATA entry), causing
  IndexOutOfBounds on the next apply after re-election
- #1 HIGH: InstallSnapshot completion gated on "did leader send last
  chunk" instead of "did follower confirm receipt"; could push matchIndex
  past boundary and promote a learner with no data
- #2 HIGH: WAL directory entry not fsync-ed after creation on POSIX
- #4 HIGH: AppendEntries batch had no byte/count cap; a backlog
  exceeding the 64 MiB frame limit caused permanent replication stall
- #5 HIGH: RESP readLine had no single-line byte cap; unauthenticated
  client could trigger unbounded buffer growth (OOM)
- #6 HIGH: pending propose/read never timed out under a minority
  partition; added configurable request deadline (default 30s)
- #7 HIGH: batchSink.commit failure was silently swallowed by the
  timer executor; node appeared alive but made no progress
- #3+#8 HIGH: stop() did not fail in-flight futures and had a data
  race on the timers EnumMap; SkiffNode shutdown order was reversed
- #10 MEDIUM: nextIndex could retreat below matchIndex+1 on stale
  out-of-order failure responses
- #11 MEDIUM: SSTable reader handles leaked on compaction failure
- #13 MEDIUM: RESP error/simple strings containing CR/LF were not
  sanitized, enabling response splitting
- audit fixes: StorageEngine.setMetrics SPI (RocksDB now exports
  metrics), INCR uses Math.addExact (overflow guard), SsTableReader
  closes handle on parse failure, dead code removed

---

## [M17 - Joint Consensus] - 2026-06-19

### Added
- Joint consensus (C_old,new) for atomic multi-server membership changes:
  during the joint phase any quorum must be a majority of both Cold and Cnew
- JointConsensusM17Test: atomic {n1,n2,n3} -> {n3,n4,n5} in one step,
  joint leader step-down, guards

### Changed
- Configuration extended to joint form (oldVoters + newVoters); simple
  configurations are the degenerate case (empty oldVoters), so all M11
  single-server tests continue to pass unchanged

---

## [M16 - Hardening and Cold-Start] - 2026-06-19

### Added
- SkiffNode fully wired (was a stub in M0): storage engine selection by
  node.storageEngine=rocksdb|lsm, Micrometer metrics, graceful shutdown
- RESP3 + HELLO [2|3] protocol negotiation
- ClusterBootstrapTest: end-to-end cold-start with LSM engine + RESP
- config/n{1,2,3}.properties ready-to-run 3-node configuration
- README cold-start guide

---

## [M15 - Observability] - 2026-06-19

### Added
- Metrics facade (NoOpMetrics / SimpleMetrics / MicrometerMetrics)
- Gauges: raft.term, commit.index, last.applied, role, is.leader,
  replication.maxlag
- Counters: election.started, leader.elected, leader.stepdown,
  propose.total, apply.total, raft.rpc.timeout, raft.propose.timeout,
  raft.read.timeout, raft.apply.commit.failed
- Timers: raft.apply.latency, lsm.flush.latency, lsm.compaction.latency
- MDC keys: nodeId, term, role, leaderId, commitIndex
- RaftStateDumper / RaftNode.stateReport(): single-line human-readable
  state snapshot
- RaftMetricsM15Test, LsmMetricsTest

---

## [M14 - JMH Benchmarks] - 2026-06-19

### Added
- StorageEnginePutGetBenchmark and RaftLogAppendBenchmark in
  skiff-bench with @Param({"rocksdb","lsm"}) for side-by-side comparison
- ./gradlew :skiff-bench:jmh target (not included in CI)
- docs/BENCHMARKS.md with baseline numbers and methodology

---

## [M13 - Hand-Written LSM Engine] - 2026-06-18

### Added
- skiff-storage-lsm: full LSM implementation from scratch:
  Crc32c, InternalKey, MemTable (ConcurrentSkipListMap),
  Wal (torn-tail recovery), SsTableWriter/SsTableReader
  (bloom filter, sparse index, atomic temp-fsync-rename + dir fsync),
  MergingInternalIterator, LsmCompactingIterator, Manifest,
  Fsync, LsmStorageEngine, LsmStorageEngineFactory
- Range tombstones (RangeTombstone) supporting truncatePrefix /
  truncateSuffix and state machine restore
- checkpoint() for point-in-time backup
- 36 new tests; the entire engine-agnostic suite passes with
  node.storageEngine=lsm and zero changes to Raft code

---

## [M12 - Fault Injection and Linearizability Torture] - 2026-06-18

### Added (part of Initial Commit through M12)
- SimChaos nemesis: partition, drop, delay, duplicate, crash-restart
- FaultyTransport decorator over real NettyRaftTransport
- End-to-end linearizability checking under combined faults + membership
  changes + concurrent clients; globally monotone event-sequence timestamps
- RaftStateDumper for reproducible failure dumps by seed
- RaftNode.stopped flag: crashed node is permanently inert against late
  async callbacks
- SimChaosTortureTest (4 cases), FaultyTransportTest (4 cases)

---

## [M0-M11 - Core Raft KV Store] - 2026-06-18

### Added
- 14-module Gradle project (skiff-common, skiff-proto, skiff-wire, 
  skiff-storage-api, skiff-storage-rocksdb, skiff-storage-lsm, 
  skiff-raft, skiff-rpc, skiff-statemachine, skiff-server, skiff-client, 
  skiff-testkit, skiff-it, skiff-bench)
- M1: Pure RaftCore (no I/O, no threads) + RaftNode single-thread
  mailbox loop, deterministic SimScheduler / SimTransport / SimClock
- M2: Multi-node leader election with randomized timeouts, partition
  fault injection, stable single leader
- M3: Full AppendEntries with fast conflict backtrack, Fig-8 commit rule,
  cross-node state machine convergence, assertInvariants
- M4: RocksDB persistence (sync=true), engine-agnostic
  StorageRaftLog / StorageRaftMeta adapters, crash-recovery tests
- M5: Netty transport (LengthFieldBasedFrameDecoder, per-peer lazy
  connection, correlation-id, timeout, reconnect)
- M6: KvStateMachine (crash-atomic idempotent apply, at-most-once
  session dedup), SkiffClient (LeaderCache, redirect-not-proxy, backoff),
  LinearizabilityChecker (Wing-Gong-Lowe + memoization)
- M7: RESP2/3 front-end (RespRequestDecoder, RespResponseEncoder,
  RespCommandHandler), proposeForResult, -MOVED redirect
- M8: Streaming state-machine snapshots (including session table),
  maybeCompact, chunked InstallSnapshot with resume
- M9: Linearizable reads via ReadIndex (heartbeat-quorum leadership
  confirmation + no-op barrier); partitioned stale leader never serves reads
- M10: Pre-Vote + leader-stickiness (no term disruption), send-time
  lease fast-path reads, TimeoutNow graceful leadership transfer
- M11: Single-server membership change: log-derived config
  (applied-on-append), learner catch-up + auto-promote, two safety
  preconditions, self-removal step-down
