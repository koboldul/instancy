<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Library source

## Purpose

Public dataflow API and implementation. Graph construction, cooperative
executor polling, operator scheduling, progress accounting, and transport are
separate layers; preserve their contracts when changing cross-cutting behavior.

## Key Files

| File | Description |
|------|-------------|
| `lib.rs` | Public module declarations, crate-level exports, feature gates, and rustdoc policy. |
| `runtime.rs` | Runtime configuration, spawn paths, I/O handles, completion, cluster setup, and shutdown. |
| `worker_pool.rs` | Custom OS-thread pool for synchronous tasks and cooperative executor polling. |
| `executor_task.rs` | Executor task state machine, wakeups, registry, and ready queues. |
| `worker.rs` | Logical worker identity, factory context, and operator activation types. |
| `execute.rs` | Topology, membership events, and lower-level execution/dataflow configuration. |
| `cancellation.rs` | One-shot hierarchical cancellation, reasons, and cancellation guards. |
| `runtime_event.rs` | Host-facing health events for degraded shared transport. |
| `error.rs` | Crate result alias, error sub-enums, and operator-context helpers. |
| `order.rs` | Partial-order traits and nested `Product` timestamp ordering. |
| `wire.rs` | Checked byte-parsing helpers for protocol decoding. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [communication](communication/AGENTS.md) | Allocation, codecs, routing, framing, sessions, and peer connections. |
| [dataflow](dataflow/AGENTS.md) | Graph builder, materialization, executors, channels, and operators. |
| [metrics](metrics/AGENTS.md) | Counters, activation timelines, tracing, and optional Chrome Trace export. |
| [progress](progress/AGENTS.md) | Capabilities, antichains, reachability, notifications, and distributed progress. |
| [providers](providers/AGENTS.md) | Logical-to-physical execution and transport adapters. |
| [scheduler](scheduler/AGENTS.md) | Per-worker dispatch, batching, and configurable scheduling policy. |

## For AI Agents

### Working In This Directory

- Keep internal executor/worker-pool/wire modules internal. Check both their
  visibility and `lib.rs` re-exports before changing public signatures.
- `RuntimeHandle` owns an isolated worker pool and executor registry. Logical
  workers are not dedicated OS threads, and ordinary operator execution is not
  a Tokio task per operator.
- Preserve the executor task's wake-during-poll path: no concurrent polls,
  duplicate enqueues, or lost wakeups. Completion must release owned futures
  and notify waiters.
- Match Tokio ownership to the caller: `TokioMode::Auto` reuses an active context
  or creates a runtime. Do not block a current-thread async executor with
  synchronous cluster setup; use `spawn_cluster_async`.
- Preserve explicit errors and cancellation context. Place new failures in the
  appropriate `error.rs` sub-enum; use existing operator-context helpers.
- Use checked wire parsers and `PartialOrder::less_equal`, not unchecked slicing
  or lexicographic timestamp comparisons.

### Testing Requirements

From the workspace root, run the smallest affected inline unit-test filter or
integration target with `--all-features`. Useful targets include
`multi_dataflow`, `runtime` unit-test filters, `scheduler_policies`,
`progress_tracking`, `multi_worker_iterate`, `staged_parallelism`, and the
transport-gated cluster suites.

For changed public/feature-dependent APIs, include the no-default-feature check
described in the parent guide, example compilation, Clippy, and rustdoc as
appropriate. `cargo fmt -p instancy` applies crate formatting.

### Common Patterns

`RuntimeHandle` materializes builder factories into ordinary or staged
executors. Wakers connect async I/O and channel readiness back to custom pool
polling. Progress, cancellation, and completion are correctness mechanisms, not
optional diagnostics.

## Dependencies

### Internal

Sibling source modules cooperate through graph/channel metadata, progress
reporting, worker contexts, and provider traits. Tests and examples are sibling
directories of `src`; the separate harness consumes the public API.

### External

Tokio/tokio-util, crossbeam, thiserror, and uuid; feature-gated tracing, codecs,
JSON export, and CRC support are declared in the crate manifest.

<!-- MANUAL: Preserve source-maintainer notes below this line. -->
