<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Design Documentation

## Purpose

Architectural explanations, implementation notes, trade-off records, and
integration studies for instancy. These documents mix descriptions of current
code with historical or aspirational designs, so source and tests remain the
authority for implemented behavior.

## Key Files

| File | Description |
|------|-------------|
| [README.md](README.md) | Design index and broad architecture overview; verify its detailed crate tree and API sketches before reuse. |
| [benchmarking.md](benchmarking.md) | Comparative benchmark scenarios, sustained-run protocol, metrics, commands, and embedded result analysis. |
| [cluster.md](cluster.md) | Distributed startup, cancellation, membership, coordinator integration, isolation, and cross-process test design. |
| [communication.md](communication.md) | In-process channels, connection ownership, pooling, shared transport, framing, sequencing, and isolation. |
| [datafusion-gap-analysis.md](datafusion-gap-analysis.md) | DataFusion integration gap study and prioritized prospective work, not a statement that every proposed API exists. |
| [decisions.md](decisions.md) | Architectural trade-offs, scheduling and API decisions, and records of design evolution. |
| [error-handling.md](error-handling.md) | Error hierarchy and propagation design plus panic-removal and poison-handling notes. |
| [execution-model.md](execution-model.md) | Worker-pool execution, I/O boundaries, staged parallelism, lifecycle, and consolidated StageExecutor design. |
| [observability.md](observability.md) | Metrics, timelines, tracing, message-envelope, and cluster-reporting design material. |
| [operators.md](operators.md) | Operator surface, extension points, control/error behavior, context, and end-to-end API sketches. |
| [progress-tracking.md](progress-tracking.md) | Capabilities, pointstamps, frontiers, loops, distributed progress, quiescence, and stage-aware tracking. |
| [serialization.md](serialization.md) | Short design sketch for codecs and exchange-data bounds; confirm signatures in current source. |
| [stage-executor.md](stage-executor.md) | Redirect to the StageExecutor section now maintained in `execution-model.md`. |

## For AI Agents

### Working In This Directory

- Read [README.md](README.md) for topic boundaries, then verify behavioral
  claims in `..\..\instancy\src` and relevant tests before editing.
- Label proposals, superseded designs, and completed implementation separately.
  Do not turn a design sketch into a claim about the current public API.
- Do not copy directory trees, defaults, type signatures, or transport behavior
  from older prose without checking source. In particular, operator computation
  uses the custom worker pool while Tokio handles async and network work.
- Keep `execution-model.md` authoritative for StageExecutor material and retain
  `stage-executor.md` as a concise redirect rather than duplicating the design.
- Keep the design index and each topic's “Back to the overview” link accurate.
- Keep methodology, environment, workload, and date attached to performance
  claims; recorded results in `..\benchmark-results.md` are not guarantees.

### Testing Requirements

- For documentation-only edits, validate every relative link, heading anchor,
  named source path, benchmark target, and test target.
- Cross-check current architecture claims against the smallest relevant source
  module and integration test. No unrelated runtime build is required for a
  guide-only change.
- If an edit changes or adds a Rust API example, make it compile in a real
  example/test or run the applicable doctest and rustdoc checks from the root
  `AGENTS.md`; standalone Markdown snippets are not tested automatically.
- Treat benchmark and stress commands as executable interfaces: confirm their
  current bench name and CLI flags in `..\..\instancy\benches` before publishing.

### Common Patterns

- Topic documents start with a focused title, short scope statement, and a link
  back to [README.md](README.md).
- Large documents preserve design history and numbered sections. Prefer a clear
  current-status note over silently rewriting historical rationale.
- Progress and iteration descriptions use `PartialOrder::less_equal`; `Product`
  progress is componentwise even though Rust `Ord` is lexicographic.
- Cluster setup is asynchronous at the transport handshake and ready barrier;
  async callers use `spawn_cluster_async`, while the sync wrapper blocks.

## Dependencies

### Internal

- `..\..\instancy\src\dataflow`, `..\..\instancy\src\progress`, and
  `..\..\instancy\src\communication` are the primary implementation evidence.
- `..\..\instancy\src\runtime.rs`, `..\..\instancy\src\worker_pool.rs`, and
  `..\..\instancy\src\executor_task.rs` define execution and scheduling behavior.
- `..\..\instancy\tests`, `..\..\instancy\benches`, and
  `..\..\instancy-integration` provide behavioral, performance, and process-level evidence.
- `..\benchmark-results.md` and `..\stress-testing.md` record measured workloads;
  `..\guide` and `..\reference` describe user-facing behavior.

### External

Rust and Cargo provide the implementation and documentation toolchain. Tokio,
tokio-util, crossbeam, thiserror, and optional serialization/tracing crates are
design dependencies; timely-dataflow and Apache DataFusion are comparison or
integration reference systems rather than workspace members.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
