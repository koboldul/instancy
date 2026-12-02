<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Communication

## Purpose

Channel allocation, serialization, peer connection management, frame routing,
and dedicated/shared cluster transport. Applications supply connections or
factories; the library handles logical dataflow/channel routing and transport
session lifetimes.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Communication module visibility, feature gates, and re-exports. |
| `allocator.rs` | Bounded in-process channel allocation. |
| `codec.rs` | `Codec`, `Data`, `ExchangeData`, codec errors, and built-in codecs. |
| `connection.rs` | Caller-supplied connection manager and reusable connection-pool abstraction. |
| `transport.rs` | Framed byte-stream protocol, readers/writers, multiplexing, and demultiplexing. |
| `transport_session.rs` | Dedicated per-dataflow peer sessions with FIFO payload and priority control. |
| `cluster_transport.rs` | Unified dedicated/shared transport and spawn configuration. |
| `shared_transport.rs` | Peer managers, connection factories, session registration, sequencing, and reconnect tasks. |
| `shared_pool.rs` | Adaptive peer connection selection, RTT statistics, and pool configuration. |
| `probing.rs` | RTT probe protocol and adaptive scaling driver. |
| `sequencing.rs` | Sequence counters, reorder buffers, and sequenced frame encoding. |
| `control_protocol.rs` | Graph handshake, ready barrier, and cluster control messages. |
| `interprocess.rs` | Worker/channel routing and serialized data/progress batches. |
| `remote_push.rs` | Nonblocking remote endpoint feeding bounded outbound frames. |
| `progress_exchange.rs` | Component-level progress broadcast/receive helpers. |
| `session.rs` | Dataflow identity, channel registration, and local/remote wiring metadata. |

## For AI Agents

### Working In This Directory

- Preserve the codec contract: `encode` appends without clearing the buffer;
  `decode` returns both the value and consumed byte count. Test concatenated
  values and malformed/truncated input when changing formats.
- Keep data and progress on the same FIFO payload lane in dedicated sessions
  and the same sequenced lane per `(dataflow_id, peer)` in shared sessions.
  Progress releasing time `T` must not overtake data at `T`.
- Control messages have a separate priority lane. RTT probes must measure
  payload congestion rather than bypassing it.
- Preserve routing isolation by dataflow/channel IDs and the shared payload
  reorder state. Do not sequence progress independently from data.
- `RemotePush` must return backpressure rather than block a worker-pool thread.
  Retain frame size, decode, checksum, and reorder-limit checks.
- Dedicated `PeerConnection`/`TransportSession` do not reconnect themselves.
  Shared peer managers use caller factories for lazy creation, scaling, and
  managed reconnection; do not claim that all transport paths reconnect.
- Respect `transport` gates while retaining non-transport codec/routing support.
  Connections are async byte streams, not necessarily plain TCP.

### Testing Requirements

From the workspace root, select relevant coverage:

```powershell
cargo test -p instancy --all-features --lib communication::
cargo test -p instancy --all-features --test inter_process --test cluster
cargo test -p instancy --all-features --test cluster_tcp --test cluster_shared_transport
```

For shared-session isolation or lifetime changes, include `parallel_dataflows`
and `parallel_cluster_tcp`. Preserve the no-default-feature configuration.
Compile affected cluster examples; use the transport benchmark only when
measuring performance, not as a substitute for correctness tests.

### Common Patterns

Worker-facing pushes enqueue bounded frames; Tokio bridges perform async I/O.
Sessions keep transport resources alive through completion. The dedicated and
shared implementations meet the same `ClusterTransport` contract.

## Dependencies

### Internal

`dataflow\id`, channel endpoints, `progress` exchange, topology in `..\execute.rs`,
runtime health events, crate errors, and checked parsers in `..\wire.rs`.

### External

Tokio I/O and channels; optional crc32fast for transport, serde/bincode for
`bincode-codec`, and tracing.

<!-- MANUAL: Preserve communication-maintainer notes below this line. -->
