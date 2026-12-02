<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Dataflow channels

## Purpose

Typed envelopes, push/pull endpoints, bounded local queues, exchange edges,
fan-out, network materialization, and executor wakeups. Channels carry both
records and the progress information needed to prove completion.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Channel exports and transport/test feature gates. |
| `envelope.rs` | Timestamped data/control payloads and per-envelope metadata. |
| `pushpull.rs` | `Push`, `Pull`, channel pairs, and exchange progress wrappers. |
| `bounded.rs` | Bounded in-process push/pull queues and default channel construction. |
| `spsc.rs` | Single-producer/single-consumer bounded ring buffers. |
| `exchange_channel.rs` | Local worker-to-worker exchange matrices and shared wake registration. |
| `exchange_message.rs` | Stage-boundary data, frontier updates, and sender completion messages. |
| `pact.rs` | Partition strategies, exchange functions, and record routing. |
| `edge_materializer.rs` | Edge-materialization interface and local implementation. |
| `network.rs` | Transport-enabled network push/pull endpoints and materializer. |
| `mock_network.rs` | Serialized-channel materializer for tests and `test-utils`. |
| `tee.rs` | Fan-out push adapter and single-versus-multiple target selection. |
| `wake.rs` | Race-safe executor notification and waker lifecycle. |

## For AI Agents

### Working In This Directory

- Distinguish temporary emptiness from exhaustion. `Pull::pull()` returning
  `None` is not a completion signal; check `is_exhausted()`.
- `Push::push` consumes its envelope on failure. The general `try_push`
  interface returns an envelope, but `TeePush` can return a placeholder after
  partial delivery. Do not blindly retry that placeholder or assume atomic
  delivery across branches; inspect the adapter's pending-delivery state.
- Keep exchange produced/consumed accounting balanced. Forward
  `set_inflight_reporter` through adapters and tee branches so exchange
  endpoints, not ordinary local branches, update in-flight counts.
- Preserve FIFO ordering of boundary data, frontier updates, and sender-done
  messages. A frontier must not overtake the data it releases.
- Local exchange matrices currently use SPSC endpoints. Preserve the
  single-producer/single-consumer ownership and atomic memory ordering when
  changing their ring buffers.
- Wake blocked peers for new data, freed capacity, and close/drop transitions.
  Before yielding, register the executor waker, re-check notifications, and
  only then return `Pending`. Clear stored wakers on executor completion.
- Network endpoints are gated by `transport`; mock networking is gated by
  tests or `test-utils`. Preserve both feature configurations and explicit
  network close signaling.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib dataflow::channels::
cargo test -p instancy --all-features --test progress_tracking --test staged_parallelism
cargo test -p instancy --no-default-features --features tracing
```

For queue changes, cover full/empty transitions, close/drop, retry ownership,
and wake races. For routing or network changes, include the matching
multi-worker and cluster integration suites; mock serialization alone does
not exercise a real peer connection.

### Common Patterns

Materializers create typed endpoints behind type-erased graph factories.
Pipeline edges remain local; exchange edges route between workers or stages.
Stage-boundary messages include progress inline. Local idle queues do not
establish distributed completion.

## Dependencies

### Internal

`progress` supplies timestamps, antichains, and in-flight reporting;
`dataflow` factories/executors own endpoint creation and activation;
`communication` supplies network codecs, framing, and cluster transport.

### External

Standard Rust atomics, ownership, and synchronization for local queues;
Tokio and the configured codec/transport dependencies for network paths.

<!-- MANUAL: Preserve channel-maintainer notes below this line. -->
