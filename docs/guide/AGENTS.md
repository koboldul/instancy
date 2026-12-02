<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# User Guide

## Purpose

Task-oriented documentation for installing instancy, building and running
dataflows, reasoning about progress, and moving from one worker to distributed
execution. Pages should teach current supported behavior and point to runnable
examples rather than repeating speculative design material.

## Key Files

| File | Description |
|------|-------------|
| [README.md](README.md) | Guide index, timely-dataflow background, page order, and links to reference material. |
| [getting-started.md](getting-started.md) | Installation, features, first pipelines, runtime use, and interactive channel I/O. |
| [core-concepts.md](core-concepts.md) | Dataflows, logical timestamps, frontiers, progress, and capabilities. |
| [building-dataflows.md](building-dataflows.md) | Builder workflow for sources, inputs, outputs, operators, and shared context. |
| [custom-operators.md](custom-operators.md) | Unary, binary, notifying, and stateful custom-operator patterns. |
| [multi-worker.md](multi-worker.md) | `spawn_multi`, exchange/distribution operators, stage parallelism, ordering, and completion. |
| [iteration.md](iteration.md) | Feedback loops, nested scopes, termination, and `Product` timestamps. |
| [distributed.md](distributed.md) | Topology, supplied transports, cluster spawning, local cluster tests, and peer failures. |
| [error-handling.md](error-handling.md) | Panic recovery, recoverable data errors, cancellation, drain, shutdown, and hang diagnosis. |
| [serialization.md](serialization.md) | Codec and `ExchangeData` concepts, custom codecs, and optional bincode support. |
| [observability.md](observability.md) | Inspection, probes, metrics, timelines, tracing, and performance diagnosis. |
| [testing.md](testing.md) | `SimpleRuntime`, production-runtime tests, multi-worker assertions, and local cluster testing. |

## For AI Agents

### Working In This Directory

- Follow [README.md](README.md)'s learning order and keep “Related Examples” and
  “Next Steps” links synchronized when a page moves or changes scope.
- Verify every signature and re-export in `..\..\instancy\src\lib.rs` plus the
  defining module. Existing snippets are not authoritative.
- `DataflowBuilder::input()` and `Pipe::output()` return `Result`; propagate or
  unwrap those results in examples. Drop all remaining `Pipe` handles before
  `build()`, which rejects outstanding references.
- Describe synchronous operator work as running on the custom worker pool.
  Tokio is used for async sources, channel/network I/O, and cluster setup.
- State feature gates explicitly. Defaults are `tracing` and `transport`;
  `SimpleRuntime` requires `test-utils`, and bincode support is optional.
- Preserve lifecycle rules in examples: close external inputs, drain bounded
  outputs while execution is active, and do not assume global worker ordering.
- Use `spawn_cluster_async` in async code. The synchronous cluster API wraps it
  with Tokio `Handle::block_on`.

### Testing Requirements

- Documentation-only guide changes require link, heading-anchor, path, feature,
  and selector validation; they do not require an unrelated full runtime build.
- Compile new or changed Rust snippets in a real file under
  `..\..\instancy\examples` or exercise them in the nearest integration test.
- Use the root `AGENTS.md` CI-equivalent checks for changed examples, doctests,
  or public documentation. Markdown code fences are not covered automatically.
- For multi-worker examples, collect every worker's output and normalize
  exchange results before assertions. For bounded outputs, drain before join.
- For iteration/progress examples, use `PartialOrder::less_equal`; componentwise
  progress ordering for `Product` is distinct from its lexicographic Rust `Ord`.

### Common Patterns

- Open with the user goal, then show the smallest current API path and explain
  lifecycle or feature constraints next to the relevant step.
- Link runnable examples from `..\..\instancy\examples` and behavioral evidence
  from `..\..\instancy\tests` instead of inventing parallel snippets.
- Keep user tutorials separate from architectural rationale in `..\design` and
  the member inventory in `..\reference\api.md`.
- Use Windows paths such as `..\..\instancy\examples` in prose and filesystem
  commands; use slash-separated URLs in Markdown links.

## Dependencies

### Internal

- `..\..\instancy\src\lib.rs` defines the supported top-level API.
- `..\..\instancy\src\dataflow\dataflow_builder.rs` and
  `..\..\instancy\src\runtime.rs` define construction, spawning, defaults, and lifecycle.
- `..\..\instancy\examples` supplies runnable usage; `..\..\instancy\tests`
  supplies multi-worker, progress, cluster, scheduling, and failure evidence.
- `..\cookbook.md` holds focused recipes, while `..\reference\api.md` provides
  the handwritten member reference.

### External

Rust 1.85 and edition 2024 apply to the library. Cargo/rustdoc validate examples
and API docs; Tokio and tokio-util appear in async, cancellation, and transport
workflows. Optional serde/bincode and tracing features must not be presented as
unconditional dependencies.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
