<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Metrics and tracing

## Purpose

Opt-in operator/channel counters, activation/frontier/transfer timelines,
execution snapshots, structured tracing, and Chrome Trace JSON export.
Instrumentation must not change dataflow progress or execution results.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Metrics configuration, collectors, snapshots, bounded timelines, and result bundles. |
| `activation.rs` | RAII guard that records elapsed activation time and processed records. |
| `tracing_integration.rs` | Tracing configuration and lifecycle/progress/connection event helpers. |
| `chrome_trace.rs` | Optional Chrome Trace exporter for Perfetto-compatible visualization. |

## For AI Agents

### Working In This Directory

- Distinguish defaults: `MetricsConfig::default()` enables operator summaries,
  but `SpawnOptions::default()` explicitly uses `MetricsConfig::none()`.
  Do not silently enable collection for every spawn.
- Preserve independently enabled categories. Disabled collection should avoid
  unnecessary timing, allocation, and atomic updates in hot paths.
- `ActivationGuard::finish` records once; dropping an unfinished guard records
  one activation with zero processed records. Avoid double-accounting.
- Keep timeline limits and minimum-duration filtering intact. A zero event cap
  means unlimited; caps apply per worker and event category.
- `chrome_trace` is gated by `chrome-trace`. Tracing helpers have no-op
  implementations without `tracing`; preserve that build configuration.
- Preserve operator/worker IDs and transfer linkage in exported events so
  concurrent workers and dataflows remain distinguishable.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib metrics::
cargo test -p instancy --all-features --test observability
cargo test -p instancy --no-default-features --features tracing
```

For spawn/cluster metrics wiring, include the relevant `cluster` tests and
`metrics_collection` example. Exporter changes need JSON structure/event
assertions with `chrome-trace` enabled, not only successful file creation.

### Common Patterns

Atomic collectors accumulate counters; snapshot methods expose owned summaries.
RAII covers activation timing and unwind paths. Timeline recording and trace
serialization are separate from the correctness-critical progress tracker.

## Dependencies

### Internal

Executor and channel instrumentation, runtime spawn options and completion
handles, and crate errors. User documentation lives in the observability pages
under workspace `docs\guide` and `docs\design`.

### External

Standard atomics, locks, and clocks; optional tracing and serde/serde_json for
feature-gated event export.

<!-- MANUAL: Preserve observability-maintainer notes below this line. -->
