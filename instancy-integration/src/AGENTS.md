<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Harness source

## Purpose

Implements the unpublished cross-process test harness: child processes, framed
TCP control, per-node actor state, predefined dataflows, and typed test I/O.

## Key Files

| File | Description |
|------|-------------|
| `lib.rs` | Exposes the coordinator, protocol, node actor, dataflow, and helper modules. |
| `coordinator.rs` | Builds and launches node children, drives their lifecycle, and collects responses. |
| `protocol.rs` | Defines framed JSON envelopes, commands, responses, events, topology, and dataflow selectors. |
| `node_actor.rs` | Handles commands, peer connections, instancy runtimes, typed ports, cancellation, and completion. |
| `dataflows.rs` | Builds every predefined graph and declares its stable input/output port names. |
| `test_helpers.rs` | Provides reusable topology, bincode, timeout, and order-independent assertion helpers. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [bin](bin/AGENTS.md) | `instancy-test-node` process entry point and coordinator handshake. |

## Control and Dataflow Contracts

- Control traffic uses one coordinator connection per node. Envelopes are a
  four-byte big-endian JSON length plus JSON; readers reject over 16 MiB.
- The request-ID `0` `Response(Error { message: node_id })` is the node
  announcement convention, not an operational error.
- Setup is `BindListener` → `ConnectPeers` → `SpawnDataflow`; send connect and
  spawn to every node before awaiting responses so peers enter concurrently.
- Higher lexical node IDs connect to lower IDs, which accept them; a separate
  two-byte-length-prefixed UTF-8 handshake identifies peers.
- Request IDs travel on the wire, but `recv_response` accepts the next response; do not pipeline unrelated commands to one node.

| Dataflow type | Ports and record types |
|---------------|------------------------|
| `PassThrough` | `data: Vec<u8>` → `results: Vec<u8>` without exchange. |
| `ExchangeRoundTrip` | `data: (u64, String)` → the same type after hash exchange. |
| `MultiEpochExchange`, `IterativeFilter` | `data: (u64, i64)` → `results: (u64, i64)`. |
| `DistributedWordCount` | `sentences: String` → `results: (String, u64)`. |
| `DistributedJoin` | `left: (u64, String)` plus `right: (u64, i64)` → joined triples. |
| `StagedFanOutFanIn`, `FilterAggregate`, `BranchMerge`, `DelayedAggregation`, `IterativeExchange` | `data: i64` → `results: i64`. |

## For AI Agents

### Working In This Directory

- Keep `DataflowType`, graphs, ports, and type-erased sender/receiver downcasts
  synchronized; mismatches become runtime errors.
- Derive the same UUID-v5 `DataflowId` from the string ID on every node.
- Preserve `spawn_blocking` around `spawn_cluster` and `join_blocking`; neither
  may block the async actor task.
- Keep loopback-only listeners, peer timeouts, and error text visible to tests.
  Cancellation currently acknowledges with `NodeResponse::Error`.
- Do not move in-process library coverage here; it belongs in `instancy\tests`.

### Testing Requirements

Run from the workspace root:

```powershell
cargo test -p instancy-integration
cargo test -p instancy-integration --test cross_process
cargo test -p instancy-integration --test comprehensive
cargo test -p instancy-integration --test failure_and_scaling
```

The coordinator invokes `cargo build`, overrides `PROTOC` with
`%USERPROFILE%\.local\protoc\bin\protoc.exe`, and requires
`target\debug\instancy-test-node.exe`. This Windows-specific path ignores
custom `PROTOC`/`CARGO_TARGET_DIR` expectations and always forces a debug
child build. CI gates only `instancy`, so run this harness explicitly.

### Common Patterns

- Serialize a `Vec<T>` with bincode inside the JSON `FeedData` command.
- Close every input sender before normal completion, then wait on all nodes.
- `CollectOutput` non-blockingly drains data, omits frontiers, and requires normalization across every local worker.
- Output channels hold 256 events; drain concurrently before completion if a
  scenario can exceed that bound.
- Coordinator limits are 30 seconds for connection, 60 for completion, two for
  stderr, and five for shutdown; peers use 10 and cluster spawn uses 15.

## Dependencies

### Internal

Uses sibling `instancy` with `transport` and `bincode-codec`; tests and the node binary consume these modules.

### External

Tokio provides async process/TCP support; dactor, dactor-ractor, and ractor host
the actor; serde JSON, bincode, and uuid provide wire data and shared IDs.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
