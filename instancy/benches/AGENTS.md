<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Benchmarks

## Purpose

Performance workloads for graph execution and transport, comparisons with
timely-dataflow, and long-running mixed-query stress. Not every target uses
Criterion: the sustained and stress targets have their own `main` and arguments.

## Key Files

| File | Description |
|------|-------------|
| `dataflow_throughput.rs` | Criterion pipeline, exchange, spawn-latency, stateful, and branching measurements. |
| `transport_throughput.rs` | Criterion dedicated/shared transport comparisons over in-memory duplex streams. |
| `comparative.rs` | Criterion single-process instancy/timely comparisons with matching worker counts. |
| `sustained_comparative.rs` | Custom two-process TCP comparative runner with a JSON control connection. |
| `stress_test.rs` | Custom mixed-load runner with failures, cancellation, system metrics, and long-duration reporting. |

## For AI Agents

### Working In This Directory

- Select a target explicitly. Do not run unqualified `cargo bench` as a routine
  check: the custom stress target defaults to six hours.
- Keep measurement boundaries explicit. `dataflow_throughput` includes graph
  construction and execution in each iteration; it does not isolate operator
  execution alone.
- Keep comparisons equivalent in worker counts, data generation, graph
  semantics, and measurement scope. The Criterion comparison is single-process;
  the sustained runner uses two processes and real TCP.
- Preserve correctness checks, child-process cleanup, backpressure handling,
  and result consumption when optimizing a workload.
- Do not confuse this stress runner with `..\examples\stress_test.rs`, whose
  default duration and workload differ.

### Testing Requirements

Compile a selected workload without starting a long run:

```powershell
cargo bench -p instancy --bench dataflow_throughput --all-features --no-run
```

Example selected runs:

```powershell
cargo bench -p instancy --bench transport_throughput --all-features
cargo bench -p instancy --bench stress_test --all-features -- --duration 60 --report-interval 10
```

Custom runners parse their own arguments; do not pass Criterion options to
them. `transport_throughput` declares `required-features = ["transport"]`.
Keep transport enabled when using the sustained TCP runner as well.

### Common Patterns

Criterion targets use `criterion_group!`/`criterion_main!` and `harness = false`.
Custom targets also use `harness = false`, but manage their own execution.
Synthetic inputs are deterministic, and sinks consume results so work is not
optimized away.

## Dependencies

### Internal

Runtime, builder, and transport APIs from `instancy`. Benchmark methodology and
recorded results live under workspace `docs`.

### External

Criterion with async Tokio support, timely-dataflow, Tokio, serde, and
platform-specific system metrics in the custom runners.

<!-- MANUAL: Preserve benchmarking notes below this line. -->
