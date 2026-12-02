<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Dataflow construction and execution

## Purpose

Logical graph construction, typed stream APIs, operator/channel factories,
materialization, and ordinary or staged execution. Logical topology and progress
topology are recorded separately and must stay consistent.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Public dataflow exports and internal module boundaries. |
| `dataflow_builder.rs` | `DataflowBuilder`, `Pipe` combinators, iteration, factories, and `LogicalDataflow`. |
| `graph.rs` | Operator/edge metadata, channel kinds, graph validation, and topology. |
| `stage.rs` | Stage identity, fused activation order, and stage inference across exchange edges. |
| `executor.rs` | Ordinary materialization, activation sweeps, progress integration, and completion. |
| `stage_executor.rs` | Per-stage workers, boundary frontiers, combined execution, and loop completion. |
| `wired_operators.rs` | Materialized channel-connected operator implementations used by builder factories. |
| `schedulable.rs` | Type-erased scheduling contracts, activation outcomes, factories, and endpoints. |
| `channel_operators.rs` | Sync/async external sources, sinks, senders, and receivers. |
| `context.rs` | Typed shared services/configuration captured during construction. |
| `control.rs` | Cross-worker management-plane error/cancellation broadcasts. |
| `id.rs` | Dataflow UUID identity used for isolation and coordination. |
| `probe.rs` | Builder/runtime probe handle and async frontier notification support. |
| `scope.rs` | Root/child scope types and nested timestamp scope metadata. |
| `stream.rs` | Lower-level typed stream edges, slots, and connections. |
| `spec.rs` | Named-input dataflow specifications and associated input/output handles. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [channels](channels/AGENTS.md) | Push/pull, bounded queues, exchange materialization, and wakeups. |
| [operators](operators/AGENTS.md) | Lower-level operator types, extension traits, and user logic handles. |

## For AI Agents

### Working In This Directory

- Builder `Pipe` combinators and lower-level `StreamEdge` extension traits are
  distinct surfaces. Trace the actual factory/wired implementation before
  changing an operator; similarly, do not confuse the two probe-handle APIs.
- Preserve logical graph edges, channel factories, and `SubgraphBuilder`
  connectivity/path summaries together, including nested and feedback edges.
- `input()` and `output()` return `Result`. Most transforms collect construction
  errors for `build()`; do not introduce new panic paths.
- Pipe cloning is fan-out. `build()` requires all live pipe references to have
  been consumed/dropped, including references inside `iterate` closures.
- Materialize independent per-worker state. Multi-worker closures are `Fn` and
  may be called for graph probing before the worker instances are built.
- Preserve both transport and non-transport distribution implementations and
  the timestamp/payload `ExchangeData` bounds on transport-enabled paths.
- Drop completed stage executors promptly so boundary pushers close. Acyclic
  staged graphs finish through channel exhaustion, not local quiescence.
- Cross-stage loops additionally require shared loop in-flight counters and
  feedback dependency release. An idle stage may still receive loop data;
  never use its local idleness alone to declare completion.
- `WorkerControl` is the management plane; channel `ControlSignal` is an
  edge-level data-plane envelope. Keep these contracts separate.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib dataflow::
cargo test -p instancy --all-features --test progress_tracking --test feedback_loops
cargo test -p instancy --all-features --test multi_worker_iterate --test staged_parallelism --test spawn_dataflow
```

Include the matching multi-worker distribution/aggregation suites for routing
changes and cluster tests for network materialization. Check the no-default
feature configuration and examples when changing public combinator bounds.

### Common Patterns

Factories erase types at the scheduling/channel boundary while wired operator
logic remains typed. Stages group pipeline-connected operators; repartition
edges separate stages. Progress notifications drive buffered output and final
completion rather than merely reporting metrics.

## Dependencies

### Internal

`progress` supplies reachability/capabilities/frontiers; `communication` supplies
cluster transport and codecs; `..\runtime.rs` selects/materializes executors;
`..\worker.rs`, cancellation, metrics, and schedulers provide execution context.

### External

Standard Rust ownership/concurrency primitives and Tokio async I/O/tasks;
uuid backs dataflow IDs, with optional codec/tracing dependencies.

<!-- MANUAL: Preserve dataflow-maintainer notes below this line. -->
