<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Runnable examples

## Purpose

Standalone demonstrations of the public builder and runtime API, including
stateful operators, iterative algorithms, multi-worker distribution, cluster
transport, observability, and cancellation.

## Key Files

| File | Description |
|------|-------------|
| `hello_dataflow.rs` | Minimal source-to-output pipeline. |
| `simple_pipeline.rs` | Chained transform combinators. |
| `spawn_pipeline.rs` | Spawned dataflow with external channel I/O. |
| `async_io_channels.rs` | Async inputs, outputs, backpressure, and completion. |
| `event_driven.rs` | Timestamped sensor events through external input/output channels. |
| `branching_pipeline.rs` | Pipe cloning and independent downstream branches. |
| `merge_streams.rs` | Combining input streams. |
| `wordcount.rs` | Stateful word-count pipeline. |
| `distinct.rs` | Per-timestamp deduplication with custom state. |
| `hashjoin.rs` | Composed hash-join example. |
| `notify_wordcount.rs` | Frontier-notification-driven word count. |
| `notify_epoch_stats.rs` | Per-epoch aggregation using notifications. |
| `delay.rs` | Per-item and per-batch timestamp reassignment. |
| `probe.rs` | Observing frontier progress. |
| `exchange.rs` | Cross-worker exchange routing. |
| `exchange_wordcount.rs` | Distributed word counting with exchange. |
| `broadcast.rs` | Replication to multiple workers. |
| `partitioned_workers.rs` | Partitioned external input to logical workers. |
| `stage_parallelism.rs` | Different parallelism across repartition boundaries. |
| `loop_demo.rs` | Feedback with `Pipe::iterate`. |
| `barrier.rs` | Repeated progress through a circulating loop token. |
| `bfs.rs` | Iterative breadth-first search. |
| `pagerank.rs` | Iterative PageRank computation. |
| `unionfind.rs` | Iterative connected-component/union-find example. |
| `pingpong.rs` | Iterative ping-pong example. |
| `cluster_basic.rs` | Basic two-node cluster execution. |
| `cluster_exchange.rs` | Cross-node exchange routing. |
| `cluster_shared_transport.rs` | Multiple dataflows using pooled peer transport. |
| `error_handling.rs` | Result-stream combinators and error branching. |
| `panic_recovery.rs` | Operator panic recovery configuration. |
| `cancellation.rs` | Cooperative cancellation. |
| `graceful_drain.rs` | Draining in-flight work on cancellation. |
| `runtime_isolation.rs` | Independent runtime instances. |
| `metrics_collection.rs` | Collecting execution metrics. |
| `stress_test.rs` | Configurable mixed-query correctness/performance stress; defaults to 50 minutes. |

## For AI Agents

### Working In This Directory

- Use the public API and keep examples small enough to explain one main
  behavior. Mirror relevant API changes here and in user-facing snippets.
- Handle `input()` and `output()` results. Consume all pipe handles before
  `build()`, and keep runtime/completion ownership explicit.
- Create mutable per-worker state inside reusable build closures. Close every
  worker's external inputs and collect all relevant worker outputs.
- Drain bounded async outputs while work runs, before joining. Keep cluster
  peer setup concurrent so handshakes and ready barriers can complete.
- Preserve feature requirements for cluster examples. Do not launch the stress
  example as a routine correctness check without a bounded duration.

### Testing Requirements

From the workspace root:

```powershell
cargo build -p instancy --examples --all-features
cargo run -p instancy --example hello_dataflow
cargo run -p instancy --example async_io_channels --all-features
```

Run the specific changed demonstration. If changing the stress example, select
a duration explicitly, for example `-- --duration 60`. Cluster examples declare
the `transport` requirement in the crate manifest.

### Common Patterns

Examples build timestamped graphs, spawn them on `RuntimeHandle`, close inputs,
and consume output or collector data. Demonstration-level `unwrap`/`expect`
usage is not a reason to add panics to the library.

## Dependencies

### Internal

Public library exports, with corresponding scenarios in `instancy\tests` and
explanations in workspace `docs\guide` and `docs\cookbook.md`.

### External

Tokio for async and network examples; serde/tracing development dependencies
where needed by codecs, reports, or diagnostics.

<!-- MANUAL: Preserve example-maintainer notes below this line. -->
