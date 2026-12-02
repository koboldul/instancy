<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Resource providers

## Purpose

Adapter contracts separating logical workers/stages/targets from physical
execution and delivery. Includes worker-pool and inline execution adapters,
plus local and in-memory cluster transport fixtures.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Provider module declarations and public adapter re-exports. |
| `execution.rs` | `ExecutionProvider`, `WorkerPoolExecution`, and immediate/deferred `InlineExecution`. |
| `transport.rs` | `LogicalTarget`, `PushEndpoint`, `TransportProvider`, and in-memory delivery implementations. |

## For AI Agents

### Working In This Directory

- Keep logical identity explicit: `LogicalTarget` includes stage, worker,
  operator, and input slot. Do not substitute physical thread/connection IDs.
- Preserve provider thread-safety bounds and generic envelope types. Transport
  resolution and locality classification are separate operations.
- `InlineExecution` is deterministic test support, not the production runtime.
  Its stage-concurrency value is reported but not enforced by inline execution.
- Preserve immediate versus deferred submission and deferred task draining.
  Worker-pool execution wraps closures as `OperatorActivation`s.
- In-memory transports do not prove network framing, reconnection, or
  serialization correctness. Their `VecDeque` endpoint is not the bounded
  queue implementation in `dataflow\channels`.
- Keep endpoint closed/flush behavior visible. Avoid introducing hidden global
  routing or execution state.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib providers::
cargo test -p instancy --all-features --test inter_process
```

For adapters used by scheduling or cluster materialization, run the affected
scheduler/cluster tests too. Preserve compilation without default transport
features.

### Common Patterns

Execution maps logical tasks to physical resources; transport maps logical
destinations to endpoints. Inline/deferred and in-memory adapters make contract
tests possible without dedicated processes or physical network connections.

## Dependencies

### Internal

Worker IDs/activations, stage IDs, message envelopes, topology, crate errors,
and the custom worker pool.

### External

Standard synchronization and collections. The worker-pool adapter delegates to
the crate's pool rather than defining another executor.

<!-- MANUAL: Preserve provider-maintainer notes below this line. -->
