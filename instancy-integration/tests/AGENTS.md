<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Cross-process tests

## Purpose

Exercises real `instancy-test-node` child processes over loopback TCP. These
tests validate distributed setup, typed data exchange, progress, iteration,
cancellation, failure tolerance, scaling, and reuse of long-lived node
processes. In-process library integration tests live in `instancy\tests`.

## Key Files

| File | Description |
|------|-------------|
| `cross_process.rs` | Covers basic lifecycle, peer meshes, data correctness, joins, cancellation, and sequential graphs. |
| `comprehensive.rs` | Covers asymmetric workers, staged graphs, many epochs, high-volume batches, iteration, and aggregation. |
| `failure_and_scaling.rs` | Covers node crashes, recovery after cancellation, concurrent graphs, larger topologies, and empty epochs. |

## For AI Agents

### Working In This Directory

- Start nodes with `TestCoordinator::start` or `start_asymmetric`, then build
  the intended `SerializableTopology`; keep node IDs aligned across both.
- Give each active graph a unique string dataflow ID. The ID determines the
  shared transport `DataflowId` and indexes node-local state.
- Follow the normal lifecycle: setup/spawn, feed typed batches, close inputs,
  wait for completion, collect every worker's output, assert, then `shutdown`.
- Use the returned worker-count map rather than assuming uniform parallelism.
- Call `kill_node` only in failure scenarios and use tolerant completion waits
  afterward. Ordinary tests should fail loudly on disconnects or node errors.
- Keep explicit `shutdown().await` on success. `Drop` starts killing remaining
  children during panic/unwind, but does not provide graceful cleanup.

### Testing Requirements

Run commands from the workspace root:

```powershell
cargo test -p instancy-integration
cargo test -p instancy-integration --test cross_process
cargo test -p instancy-integration --test comprehensive
cargo test -p instancy-integration --test failure_and_scaling
cargo test -p instancy-integration --test cross_process test_two_node_exchange -- --exact
```

These targets are Cargo's auto-discovered integration-test files. The harness
builds the node binary once per test process, then launches one OS process per
declared node. Tests need `cargo` on `PATH`, free loopback ports, permission to
spawn children, and a usable
`%USERPROFILE%\.local\protoc\bin\protoc.exe`.

The helper always invokes a debug build and then looks in workspace
`target\debug`; `cargo test --release` still launches a debug child. A custom
`CARGO_TARGET_DIR`, absent Windows-style `PROTOC`, or non-Windows environment
can fail before a test body runs. Repository CI does not execute this crate.

### Common Patterns

- Encode each command payload as bincode `Vec<T>` matching the selected
  `DataflowType`; decode each returned batch using the corresponding output type.
- Aggregate across every node and local worker. Sort records or use
  `BTreeMap` keyed by timestamp/key instead of asserting global arrival order.
- Close all inputs before normal `wait_for_completion`; open senders retain
  progress capabilities and prevent completion.
- Collecting after completion is safe only while buffered output stays below
  the 256-event channel bound. Drain during execution for larger event counts.
- Cancellation assertions expect `success == false` and an error containing
  `cancel`. Crash tests assert bounded return and cleanup, not universal
  survivor success for exchange graphs.
- Avoid sleeps. Coordinator, peer, spawn, and completion paths already use
  bounded timeouts and include node stderr on ordinary disconnect failures.

## Dependencies

### Internal

Uses `TestCoordinator`, protocol types, predefined dataflows, and the
`instancy-test-node` binary from `instancy-integration`; distributed execution
ultimately exercises the sibling `instancy` library.

### External

Tokio supplies the async test runtime. bincode and serde encode typed batches.
The tests also depend on OS child-process and loopback TCP behavior.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
