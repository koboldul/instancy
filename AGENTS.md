<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# instancy workspace

## Purpose

Rust workspace for an asynchronous implementation of timely-dataflow concepts:
timestamped streams, partially ordered frontiers, capabilities, and nested
iteration. Synchronous operators share a custom worker pool; Tokio drives async
I/O and transport. The workspace contains the published `instancy` library and
the unpublished `instancy-integration` cross-process test harness.

## Key Files

| File | Description |
|------|-------------|
| `Cargo.toml` | Workspace members and Cargo feature resolver. |
| `Cargo.lock` | Resolved dependencies for the workspace. |
| `README.md` | Project overview, usage examples, and documentation entry points. |
| `CHANGELOG.md` | User-visible changes and release history. |
| `LICENSE` | MIT license and attribution. |
| `.gitignore` | Build-artifact and stress-result exclusions. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [.github](.github/AGENTS.md) | Repository instructions, local agent hooks, and CI. |
| [docs](docs/AGENTS.md) | Usage guides, design material, API reference, and performance notes. |
| [instancy](instancy/AGENTS.md) | Published dataflow library, examples, benchmarks, and integration tests. |
| [instancy-integration](instancy-integration/AGENTS.md) | Actor-driven tests that launch real node processes. |

## For AI Agents

### Working In This Directory

- Run Cargo commands from this workspace root. The library declares edition 2024
  and Rust 1.85; CI uses stable Rust. The harness uses edition 2021.
- Read `.github\copilot-instructions.md` and the closest nested `AGENTS.md`
  before changing an area. Keep generated artifacts in `target` and private
  agent state out of source documentation.
- Check current definitions in `instancy\src\lib.rs` and implementation files
  before copying narrative snippets. For example, `DataflowBuilder::input()`
  and `Pipe::output()` return `Result`.
- Keep source changes, directly affected examples/tests, and public documentation
  consistent. Add module-specific errors in `instancy\src\error.rs`; new root
  error variants are for failures shared by at least three unrelated modules.

### Testing Requirements

CI gates target `instancy`, not the entire workspace. In PowerShell, set warning
flags in the same process as the relevant Cargo command:

```powershell
$env:RUSTFLAGS = '-Dwarnings'
cargo check -p instancy --all-features
cargo build -p instancy --examples --all-features
cargo clippy -p instancy --all-features --lib --tests -- -D warnings
cargo fmt -p instancy -- --check
cargo test -p instancy --all-features -- --test-threads=4
```

Use the smallest relevant test target while developing. Check
`cargo test -p instancy --no-default-features --features tracing` when changing
feature-dependent APIs. Run `cargo test -p instancy-integration` for the separate
process harness; its prerequisites are documented in its nested guide.

For public Rust documentation, use:

```powershell
$env:RUSTDOCFLAGS = '-Dwarnings'
cargo test -p instancy --doc --all-features
cargo doc -p instancy --all-features --no-deps
```

Documentation-only guide changes require path and factual checks, not unrelated
runtime builds. The library denies broken rustdoc intra-doc links.

### Common Patterns

- `DataflowBuilder` and cloneable `Pipe` handles record a graph and factories;
  `build()` validates the graph, and spawning materializes it for execution.
  Consume or drop all pipe handles before `build()`.
- Multi-worker builder closures are reusable `Fn` closures. Auto-parallelism
  probes the graph before building workers; create worker-local mutable state
  inside the closure.
- Default spawning enables auto-parallelism and per-stage parallelism.
  `.auto_parallelism(false)` alone does not select uniform stages;
  `.per_stage_parallelism(false)` does.
- Close external inputs and drain bounded outputs before waiting for completion.
  Do not assume global arrival order across workers.
- Use `PartialOrder::less_equal` for progress. `Product` timestamp progress order
  is componentwise, while its Rust `Ord` is lexicographic.
- Preserve capability, message, and loop in-flight accounting. Local idleness
  alone does not establish distributed completion.
- Async cluster callers use `spawn_cluster_async`. Peer setup must run
  concurrently because handshakes and the ready barrier wait for remote peers.

## Dependencies

### Internal

The harness depends on the library; the published library does not depend on the
harness. `docs\guide\README.md` and `docs\design\README.md` index user and design
documentation respectively.

### External

Tokio and tokio-util provide async I/O and cancellation support; crossbeam
provides worker-pool primitives; thiserror defines errors; uuid supplies IDs.
Default library features are `tracing` and `transport`; `bincode-codec`,
`chrome-trace`, and `test-utils` are optional. `SimpleRuntime` requires
`test-utils`.

<!-- MANUAL: Add durable workspace notes below this line; preserve them on regeneration. -->
