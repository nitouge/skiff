# Roadmap

This file summarises what Skiff has achieved and what comes next.
For the complete milestone-by-milestone implementation log (M0 through M18, with
deliverables, exit criteria, and per-milestone review findings) see
docs/ROADMAP.md.

---

## Current state: M0-M18 complete

Every milestone has shipped, been tested, and passed an adversarial multi-agent audit
(0 CRITICAL/HIGH confirmed bugs on the feat-review branch).

| Area | Status |
|---|---|
| Leader election (Pre-Vote + lease + transfer) | complete |
| Log replication and commit (Fig-8 safety) | complete |
| Crash recovery and persistence (RocksDB + LSM) | complete |
| Netty transport + Protobuf RPC | complete |
| KV state machine (crash-atomic, at-most-once) | complete |
| RESP2/3 front-end (redis-cli compatible) | complete |
| Snapshot and log compaction (chunked InstallSnapshot) | complete |
| Linearizable reads (ReadIndex) | complete |
| Runtime membership change (single-server + joint consensus) | complete |
| Fault injection + linearizability torture test | complete |
| Hand-written LSM engine (StorageEngine SPI) | complete |
| JMH benchmarks (RocksDB vs LSM) | complete |
| Micrometer observability + Admin HTTP endpoints | complete |
| Production-readiness audit + hardening | complete |

---

## M19 - Service-discovery primitives (planned, not started)

Motivation: Skiff is a candidate backend for the Conduit RPC framework's service
registry. Three capabilities are needed that Skiff does not yet have:

- Prefix SCAN / range query (SCAN conduit/registry/ returns all matching keys)
- TTL / lease (SET key val EX seconds, deterministic expiry via replicated ops)
- WATCH / keyspace notifications (push events to subscribed clients on key change)

These are independently useful beyond the Conduit use case. They are designed to be
added without any changes to the Raft consensus layer. The detailed step-by-step
implementation plan is in docs/M19-PLAN.md; the three sub-milestones are:

| Sub-milestone | Primitive | Complexity |
|---|---|---|
| M19a | Prefix SCAN / KEYS | Low - pure read, no proto change, no log entry |
| M19b | TTL / lease + EXPIRE_SWEEP | Medium - deterministic clock in proto, replicated sweep |
| M19c | WATCH / keyspace notifications | High - post-apply push hook, leader-only, subscribe lifecycle |

---

## Stretch goals (no timeline)

- Multi-Raft / sharding: partition the key space across multiple Raft groups
  (group_id in the wire protocol is already reserved). Requires a routing layer and
  cross-group transaction semantics.
- Pipelined replication: batch multiple in-flight AppendEntries rounds per follower
  without waiting for each ack; the current implementation sends one batch and waits.
- Leveled LSM compaction: the current full-merge compaction is correct and simple but
  O(all-data) per run; a leveled or tiered strategy would reduce write amplification at
  larger data volumes.

---

## Hardening backlog

Open hardening items (SSTable data-block CRC, control-plane frame tiering, idle
timeouts, quality-gate CI job) are tracked in BACKLOG.md.
