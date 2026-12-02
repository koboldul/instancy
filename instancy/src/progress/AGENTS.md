<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Progress tracking

## Purpose

Correctness machinery that computes which timestamps can still reach operator
inputs. Capabilities and in-flight message counts propagate through graph
reachability to produce frontiers, trigger notifications, and establish safe
completion across workers and nested scopes.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Progress subsystem overview and module visibility. |
| `timestamp.rs` | Timestamp and path-summary traits, including nested timestamp support. |
| `capability.rs` | Capability clone/drop/delay/downgrade accounting and capability sets. |
| `change_batch.rs` | Lazily consolidated timestamp/count deltas. |
| `frontier.rs` | Minimal antichains under the timestamp partial order. |
| `mutable_antichain.rs` | Incremental multiset counts and frontier maintenance. |
| `reachability.rs` | Graph/path-summary compilation and pointstamp implication propagation. |
| `operate.rs` | Port connectivity, progress reporters, and operator progress contracts. |
| `subgraph.rs` | Graph registration, runtime progress tracking, and typed/projected boundary reporters. |
| `notificator.rs` | Coalesced timestamp notifications released by input frontier advancement. |
| `progress_channel.rs` | FIFO cross-worker capability/message delta exchange and wakeups. |
| `network_progress.rs` | Network batch encoding, validation, and async progress bridges. |
| `frontier_aggregator.rs` | Per-sender frontier snapshots and completion aggregation at stage inputs. |

## For AI Agents

### Working In This Directory

- Use `PartialOrder::less_equal` for logical time, including `Product` values.
  Sorting by Rust `Ord` is not proof of progress comparability.
- Creating/cloning a capability adds a hold; dropping removes it. Downgrades
  pair old/new changes atomically, and delayed times must be greater-or-equal
  in the partial order, not merely lexicographically later.
- Preserve both source-capability and target in-flight-message accounting.
  Empty operator-local queues do not mean all reachable work is complete.
- Boundary reporters inside loops may have `Product` timestamps while an outer
  tracker uses the outer coordinate. Keep projection and fresh per-worker
  reporter cloning consistent; sharing reporters across clones can hide work.
- Distinguish delta exchange from frontier snapshots. Deltas are non-idempotent:
  dropping or duplicating an update corrupts the frontier. Preserve FIFO
  acquire/release order and receiver wakeups.
- Network bridges must retain progress through bounded transport backpressure;
  do not replace the intermediary with lossy `try_send` handling.
- A notification at `t` is ready only when the combined input frontier no longer
  has an element less-or-equal to `t`. Equality does not establish completion.
- A stage input tracks every upstream sender. One sender finishing cannot clear
  another sender's frontier; completed senders contribute empty antichains.
- Preserve network decode bounds/checksums and checked byte parsing. Keep
  network support feature-gated without breaking local progress.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib progress::
cargo test -p instancy --all-features --test progress_tracking --test feedback_loops
cargo test -p instancy --all-features --test multi_worker_iterate --test staged_parallelism
```

For boundary or network changes, include `spawn_dataflow`, aggregation/distribution
suites, and relevant cluster tests. Cover incomparable product times, empty
inputs, multiple epochs, delayed workers, and cross-stage loops as appropriate
to the behavior changed. Retain no-default-feature support.

### Common Patterns

Construction compiles connectivity and path summaries; execution drains
reporters and propagates implications. Antichains represent lower bounds, not
single scalar watermarks. Frontier snapshots, capability counts, message
counts, and loop in-flight counters are related but not interchangeable.

## Dependencies

### Internal

`..\order.rs`, graph/channel metadata, ordinary and staged executors, channel
wakeups, communication codecs/sessions, errors, and checked `..\wire.rs` parsing.

### External

Mostly standard collections and synchronization. Tokio bridges and crc32fast
support transport-enabled network progress.

<!-- MANUAL: Preserve progress-maintainer notes below this line. -->
