# Backlog

Known limitations, deferred hardening items, and small technical debt - as opposed to
ROADMAP.md, which covers new feature milestones. Most items here come out of the
production-readiness audit on the `feat-review` branch (see docs/CODE-REVIEW.md for full
methodology, findings, and rationale).

None of these are known Raft safety/correctness bugs - the audit confirmed 0
CRITICAL/HIGH issues remaining there. Some items below (e.g. SSTable data-block
checksums) are data-integrity or operability gaps rather than consensus bugs. These are
gaps you'd want to close before running Skiff against untrusted clients or at a scale
where the current simplifications start to hurt.

---

## Production operability

- [ ] SSTable data-block checksums. WAL and MANIFEST already have CRC32C/magic, but
  SSTable data blocks only have a footer magic - silent disk corruption in a data block
  would currently be returned as if it were valid. `Crc32c` already exists in
  `skiff-common`; add per-block CRC32C to `SsTableWriter`/`SsTableReader` and verify on
  read, raising `StorageException` on mismatch.
  (docs/CODE-REVIEW.md, section 5, item 4)
- [ ] Control-plane frame size tiering. All RPC message types currently share a single
  64 MiB frame cap (`RpcConstants.MAX_FRAME_BYTES`) and the Raft port has no
  authentication. A small unauthenticated message (e.g. RequestVote) can still be padded
  up to 64 MiB, and `EnvelopeDecoder` heap-copies the full frame per message - DoS
  amplification risk. Split the cap so control-plane RPCs (vote/heartbeat) use a small
  limit (around 1 MiB) and only InstallSnapshot uses the large one; pair with ACL/auth on
  the Raft port if deploying outside a trusted network.
  (docs/CODE-REVIEW.md, section 5, item 3)
- [ ] Idle timeout and connection cap on RESP/RPC. Neither `RespServer` nor
  `NettyRaftServer`/`NettyRaftTransport` has an `IdleStateHandler` or a max-connections
  limit - idle or malicious connections can be held open indefinitely. Exception logging
  on close is already in place (`exceptionCaught` logs WARN/DEBUG before closing).
  (flagged during the production audit; not yet scheduled)

## Design trade-offs kept as-is (documented, not planned for change)

- No CheckQuorum. A partitioned leader that still believes it holds leadership does not
  proactively step down; safety instead comes from ReadIndex (stale reads never served)
  plus a step-down on seeing a higher term once the partition heals. Client-side pain
  from this (pending requests piling up) is bounded by a configurable request deadline
  (default 30s), not by adding CheckQuorum - that would require changing the semantics
  `ReadIndexM9Test` locks in. Revisit only if faster failover becomes a real requirement.
  (docs/CODE-REVIEW.md, section 5, item 5)
- `Fsync.syncDir` is a no-op on Windows. NTFS gives Skiff no directory-fsync barrier;
  persistence on that platform relies on ordered metadata writes instead. Full fsync
  semantics apply when deployed on Linux. This is a platform fact, not something the
  code can fix. (docs/CODE-REVIEW.md, section 5, item 6)
- LSM compaction is full-merge, not leveled. Correct and simple, but O(all live data) per
  compaction rather than incremental. Fine at the data volumes this project targets;
  revisit only if LSM write amplification becomes a measured problem.
- LZ4 wire compression evaluated, not adopted (M14): benchmarking showed fsync and JNI
  calls dominate latency, not payload size, so compression wouldn't move the needle.

## Deferred performance work (not correctness-affecting)

- [ ] LSM prefix compression for SSTable keys (many keys share long prefixes in a KV
  workload; currently stored in full).
- [ ] LSM block cache for hot data blocks (currently every data-block read goes to the
  underlying file).
- [ ] Checkpoint via hard links instead of copy (`LsmStorageEngine.checkpoint()`
  currently copies MANIFEST + SSTables + WAL; hard links would make this near-instant on
  filesystems that support them).
- [ ] Netty backpressure tuning: `AUTO_READ` + `isWritable()` is wired in but not tuned
  beyond the defaults; revisit under sustained high-throughput load if replication lag
  becomes an issue.
- [ ] CI workflow. There is no `.github/workflows/ci.yml` yet - `./gradlew build` is run
  locally only. Once added, it should run on Ubuntu and Windows (see CONTRIBUTING.md).
- [ ] Quality-gate CI job: `spotlessCheck` + ErrorProne + `-Werror` are intentionally not
  enabled yet, so that early milestones weren't blocked on formatting rather than the
  Raft/storage learning itself. Needs generated protobuf sources excluded from lint
  before enabling, and depends on the CI workflow above existing first.

## Recently closed (kept for audit-trail continuity)

The audit originally flagged these two as deferred; both have since been implemented:

- [x] Session table LRU - unbounded growth of the at-most-once dedup table is fixed by
  deterministic, index-based GC in `KvStateMachine` (see CHANGELOG.md, "Post-Audit
  Hardening").
- [x] Metrics HTTP endpoint - Micrometer was wired but had no scrape endpoint; closed by
  the `AdminServer` addition (`/metrics`, `/status`, `/leader`, `/healthz`).

---

See ROADMAP.md for M19 (service-discovery primitives: TTL/lease, watch, prefix SCAN) and
further stretch goals (multi-Raft sharding, pipelined replication).
