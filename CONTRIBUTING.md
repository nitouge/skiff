# Contributing to Skiff

Thanks for your interest in Skiff. This project builds a Raft consensus + distributed
KV store from scratch in Java, prioritizing correctness and learning value alongside a
production-shaped design. Contributions that keep that spirit - well-tested,
well-explained, and true to the existing architecture - are welcome.

## Before you start

For anything beyond a small fix (a new command, a change to Raft core, a new storage
engine feature), please open an issue first to discuss the approach. This project has
non-obvious invariants (see docs/ARCHITECTURE.md and docs/DESIGN.md) - a short
discussion up front saves a lot of rework later.

For small, well-scoped fixes (typos, a clear bug with a reproducible test, a doc
correction), feel free to open a PR directly.

## Development setup

- JDK 17 is required (the toolchain targets Java 17 everywhere; `gradle.properties`
  points at a local path - adjust it or rely on Gradle's toolchain auto-detection).
- Build and test:
  ```sh
  ./gradlew -q javaToolchains   # sanity check: should list a JDK 17
  ./gradlew build               # compiles all modules + runs tests
  ```
- See README.md for cold-starting a 3-node cluster and docs/RUNBOOK.md for the full
  test/build/troubleshooting reference.

## Code style

- Follow the structure and idioms already in the module you're touching. Skiff
  separates pure decision logic (`RaftCore`, no I/O, no threads, no real clock) from
  effectful execution (`RaftNode`) - new Raft-core logic should preserve that split.
  See docs/STATE-OWNERSHIP.md for which class owns which piece of state.
- New public classes/methods get Javadoc explaining *why*, not *what* - the existing
  code favors comments on non-obvious invariants and trade-offs over restating the
  code.
- `-Xlint:all` runs locally as a warning; keep new code lint-clean.
- Match existing indentation (4 spaces) and package layout (public API in the module's
  root package, implementation details in sub-packages like `.core`, `.memory`).

## Testing expectations

This project is test-first and treats untested changes to Raft/storage code as
incomplete:

- Raft core / consensus changes: add a deterministic simulation test under
  `skiff-raft/src/test/.../sim/` using `SimCluster`/`SimNetwork` (see existing
  `*Test.java` files there for the pattern - seeded, deterministic, byte-for-byte
  reproducible).
- Storage engine changes: if the change affects `StorageEngine` SPI behavior, run it
  through the engine-agnostic contract tests (`StorageEngineContractTest` and friends)
  against both RocksDB and the hand-written LSM engine.
- State machine / RESP changes: add or extend a linearizability-checked test
  (`skiff-testkit`'s `LinearizabilityChecker`) if the change affects read/write
  visibility semantics.
- Run the full suite before opening a PR:
  ```sh
  ./gradlew build
  ```
  For consensus-adjacent changes, also run the torture tests explicitly:
  ```sh
  ./gradlew :skiff-raft:test --tests "*Torture*"
  ```

If you're fixing a bug, add a regression test that fails before your fix and passes
after - that's the pattern every fix in docs/CODE-REVIEW.md follows.

## Commit messages and PRs

- Keep commits focused; one logical change per commit.
- PR titles should be concise (under ~70 chars); put details in the description.
- In the PR description, state what changed, how you tested it, and any known
  limitations or follow-up work.
- CI is not wired up yet (see BACKLOG.md, "Quality-gate CI job"); until it is, run
  `./gradlew build --no-daemon --stacktrace` locally and make sure it's green before
  requesting review.

## Reporting bugs / proposing features

- Bugs: open an issue with a reproduction if possible - for consensus bugs, a seeded
  simulation test reproduces deterministically and is the most useful thing you can
  attach.
- Features: check ROADMAP.md and BACKLOG.md first - your idea may already be scoped
  there. Open an issue to discuss scope before writing code.

## Questions

If something about the architecture or a design decision isn't clear, check docs/
first - it's extensive and most "why did they do it this way" questions are answered
there (particularly docs/ARCHITECTURE.md and docs/CODE-REVIEW.md). If it's still
unclear, open an issue.
