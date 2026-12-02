# Repository instructions

## Build, test, and lint

Run Cargo commands from the workspace root. CI uses stable Rust; `instancy`
declares Rust 1.85 and edition 2024. The CI gates in `.github\workflows\ci.yml`
target `instancy`, not the entire workspace.

CI sets `RUSTFLAGS=-Dwarnings`. In PowerShell, set
`$env:RUSTFLAGS = '-Dwarnings'` in the same session as the Cargo commands.

```powershell
cargo check -p instancy --all-features
cargo build -p instancy --examples --all-features
cargo clippy -p instancy --all-features --lib --tests -- -D warnings
cargo fmt -p instancy -- --check
```

Apply formatting with `cargo fmt -p instancy`.

```powershell
# Library unit, integration, and documentation tests
cargo test -p instancy --all-features -- --test-threads=4

# One integration test target
cargo test -p instancy --all-features --test progress_tracking

# One exact test within that target
cargo test -p instancy --all-features --test progress_tracking frontier_advances_after_input_close -- --exact

# Configuration without default features or transport
cargo test -p instancy --no-default-features --features tracing

# Separate cross-process integration harness
cargo test -p instancy-integration
```

Default features are `tracing` and `transport`. `SimpleRuntime` is available only
with `test-utils`; `--all-features` includes it and the optional codecs/tracing
export features.

The cross-process harness builds and launches `instancy-test-node` automatically.
Its coordinator currently overrides `PROTOC` with
`%USERPROFILE%\.local\protoc\bin\protoc.exe` during that build and looks for the
binary in the workspace's `target\debug`. Keep the default Cargo target directory
and debug profile for these harness tests.

```powershell
cargo test -p instancy --doc --all-features
cargo doc -p instancy --all-features --no-deps
cargo run -p instancy --example hello_dataflow
```

For the documentation build, CI also sets `RUSTDOCFLAGS=-Dwarnings`
(`$env:RUSTDOCFLAGS = '-Dwarnings'` in PowerShell). The library denies broken
intra-doc links.

## Architecture

- **Workspace boundaries:** `instancy` is the published dataflow library.
  `instancy-integration` is an unpublished actor-based test harness:
  `TestCoordinator` controls child node processes, each hosting a `DataflowAgent`
  and an instancy runtime. Library runtime and in-process cluster tests live in
  `instancy\tests`.
- **Construction versus execution:** `DataflowBuilder` and its cloneable `Pipe`
  handles record a logical graph, operator/channel factories, and separate
  progress metadata in `instancy\src\dataflow\dataflow_builder.rs`.
  `build()` validates the graph and infers stages separated by exchange edges,
  producing a `LogicalDataflow`. Runtime spawning materializes the factories
  into channels and runnable operators.
- **Two execution layers:** `RuntimeHandle` owns an isolated custom worker pool
  and executor registry. `instancy\src\worker_pool.rs` and
  `instancy\src\executor_task.rs` cooperatively poll dataflow executors on shared
  OS threads; logical workers are not dedicated threads. Tokio drives async
  sources, channel I/O, and network tasks. `DataflowExecutor` handles ordinary
  execution; `StageExecutor` and `CombinedStageExecutor` handle staged execution
  with different parallelism across repartition boundaries.
- **Progress is part of correctness:** `instancy\src\progress\subgraph.rs`
  propagates capability and in-flight message changes through reachability
  metadata to compute frontiers: the earliest timestamps that may still arrive.
  Operators use these frontiers for notifications and completion. `iterate`
  introduces nested `Product` timestamps; cross-stage loops also require shared
  in-flight counters in `instancy\src\dataflow\stage_executor.rs`.
- **Distributed execution:** Topology maps logical workers onto nodes. The
  application supplies connections or connection factories; the communication
  layer provides codecs, framing, and routing by dataflow/channel IDs. Dedicated
  sessions and shared peer pools use the same cluster transport abstraction.
  Startup validates a graph fingerprint and common `DataflowId`, then waits at
  a ready barrier before execution.

## Key conventions

- `DataflowBuilder::input()` and `Pipe::output()` return `Result`; most transform
  combinators return another `Pipe`, with graph-construction errors surfaced by
  `build()`. Cloning a pipe creates fan-out. Consume or drop every remaining
  pipe handle before calling `build()`, which rejects outstanding references.
- Multi-worker build closures are reusable `Fn` closures. Auto-parallelism first
  calls the closure to probe the graph, then workers build their own instances.
  Create per-worker mutable operator state inside the closure; do not treat it
  as one-time setup. Cluster peers must build compatible graphs with the same
  topology and `DataflowId`.
- Default spawn options enable auto-parallelism and per-stage parallelism.
  Stage 0 uses at least the number of `input()` plus `source_async()` sources
  and the supplied `num_workers`; unspecified downstream parallelism inherits
  that count. `.auto_parallelism(false)` alone retains per-stage mode.
  `.per_stage_parallelism(false)` also disables auto-parallelism and selects
  uniform explicit worker counts.
- Close or drop all external input senders to release their progress holds.
  Drain bounded async outputs while execution is running, before waiting for
  completion, to avoid backpressure deadlocks. Multi-worker tests collect all
  workers' outputs; normalize exchange results by timestamp/value rather than
  assuming a global arrival order.
- Use `PartialOrder::less_equal` for timestamp/frontier logic.
  `Product` has componentwise progress ordering but lexicographic Rust `Ord`
  (`instancy\src\order.rs`). Preserve capability, boundary-message, and loop
  in-flight accounting: local idleness does not prove distributed completion.
  Acyclic staged graphs finish by channel exhaustion, not loop-quiescence rules.
- Distribution methods have separate `transport` and non-transport
  implementations. With `transport` enabled, both timestamps and exchanged
  payloads need `ExchangeData`, even for local multi-worker execution. Preserve
  both feature configurations when changing these APIs. In
  `instancy\src\communication\codec.rs`, `Codec::encode` appends to its buffer and
  `decode` returns the number of bytes consumed.
- Shared transport data and progress must remain on the same sequenced payload
  lane per `(dataflow_id, peer)` so progress cannot overtake the data it releases.
  Control messages have a separate priority lane; see
  `instancy\src\communication\shared_transport.rs`.
- Async callers use `spawn_cluster_async`; synchronous `spawn_cluster` wraps
  it with Tokio `Handle::block_on`. Start peer setup concurrently because the
  handshake and ready barrier wait for remote peers.
- Errors are organized by source module in `instancy\src\error.rs`. Add errors
  to the relevant sub-enum and use the crate's `Result`/operator-context helpers.
  Reserve new root `Error` variants for errors shared by at least three unrelated
  modules.

Use `README.md` and `docs\guide\README.md` for usage, and
`docs\design\README.md` for design context. Check public signatures and re-exports
in `instancy\src\lib.rs` and current examples/tests when adapting documentation
snippets.
