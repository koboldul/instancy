<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Library integration tests

## Purpose

Black-box coverage of the library's public API: progress, operators, multi-worker
and staged execution, cancellation, concurrent runtimes, and simulated or TCP
cluster transport. The actor-driven child-process harness is a separate crate.

## Key Files

| File | Description |
|------|-------------|
| `progress_tracking.rs` | Input closure/advancement, notifications, probes, and nested timestamp progress. |
| `feedback_loops.rs` | Single-worker loop convergence and edge cases. |
| `multi_worker_iterate.rs` | Distributed iteration, cross-stage feedback, nested loops, and quiescence regressions. |
| `staged_parallelism.rs` | Asymmetric fan-out/fan-in and explicit per-stage execution. |
| `spawn_dataflow.rs` | Auto-parallelism probing and heterogeneous stage routing. |
| `multi_worker_aggregation.rs` | Reduce, fold, distinct, count, gather, and rebalance across workers. |
| `multi_worker_branch_distribution.rs` | Branch routing combined with distribution and aggregation. |
| `multi_worker_broadcast.rs` | Replication, multiple epochs, and downstream composition. |
| `advanced_dataflows.rs` | BFS, windowing, staged pipelines, error routing, and nested loops. |
| `delay_operator.rs` | Timestamp reassignment and windowing behavior. |
| `edge_cases.rs` | Empty inputs, large batches, deep pipelines, and sparse progress. |
| `multi_dataflow.rs` | Shared-pool concurrency, fairness, panic propagation, and runtime shutdown. |
| `scheduler_policies.rs` | FIFO, priority, aging, and shared-worker behavior. |
| `graceful_drain.rs` | Successful drain, immediate cancellation, and drain timeout. |
| `timeout.rs` | External cancellation tokens for single/multi-worker execution. |
| `observability.rs` | Metrics, tracing, timelines, and frontier event wiring. |
| `cluster.rs` | In-memory duplex cluster startup, exchange, cancellation, and metrics. |
| `cluster_tcp.rs` | Real TCP cluster transport, epochs, workers, and ignored stress cases. |
| `cluster_shared_transport.rs` | Shared peer connections, session lifetime, and reconnect behavior. |
| `inter_process.rs` | Session/routing/progress components and simulated inter-node delivery. |
| `parallel_dataflows.rs` | Concurrent dataflow isolation on shared runtime/transport resources. |
| `parallel_cluster_tcp.rs` | Concurrent dedicated TCP sessions sharing runtime worker pools. |
| `rolling_upgrade.rs` | Membership changes, node replacement, failure, and rejoin. |

## For AI Agents

### Working In This Directory

- Reuse the relevant file's setup/collection helpers. Keep timeouts around
  asynchronous completion so regressions fail rather than hang.
- Close or drop all workers' external input senders, including idle workers.
  Retained senders hold progress open.
- Collect outputs from every participating worker. Sort timestamp/value results
  when cross-worker arrival order is not part of the contract.
- Drain bounded async outputs concurrently with execution. Do not block the
  Tokio executor with synchronous waits needed by its own I/O tasks.
- Preserve `transport`/`tracing`/export feature gates. TCP tests and simulated
  transports exercise different paths; one is not a substitute for the other.
- Cover loop and acyclic staged completion separately. Empty queues do not
  establish loop quiescence while boundary messages remain in flight.

### Testing Requirements

Run from the workspace root. Select the affected integration target, then broaden
only as required by the changed behavior:

```powershell
cargo test -p instancy --all-features --test progress_tracking
cargo test -p instancy --all-features --test progress_tracking frontier_advances_after_input_close -- --exact
cargo test -p instancy --all-features --test multi_worker_iterate --test staged_parallelism
cargo test -p instancy --tests --all-features -- --test-threads=4
```

Use the no-default-feature configuration from the parent guide when touching
feature-dependent behavior. Ignored TCP stress tests require explicit opt-in;
do not silently include them in routine checks.

### Common Patterns

Tests construct graphs through reusable closures, use bounded completion waits,
and compare complete output sets rather than global scheduling order. Some
test files include local helpers instead of a shared test-support module.

## Dependencies

### Internal

Public API from `instancy`, plus selected public communication/progress/provider
modules for component-level transport tests. Cross-process actor tests belong
under `instancy-integration\tests`.

### External

Tokio test runtimes and timeout utilities, in-memory duplex streams or loopback
TCP, and tracing/serde development dependencies where a scenario needs them.

<!-- MANUAL: Preserve integration-test notes below this line. -->
