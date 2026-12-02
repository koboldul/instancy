<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Operator types and handles

## Purpose

Lower-level streaming operator types, `StreamEdge` extension traits, and the
input/output/notification handles used by user logic. Public `Pipe`
combinators and their materialized implementations also live in the parent
dataflow directory; this directory is not their sole execution path.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Operator modules, re-exports, and composition-test inclusion. |
| `handles.rs` | Input/output sessions, notifications, and capability-owning `NotifyContext`. |
| `unary.rs` | Single-input operator and lower-level extension trait. |
| `binary.rs` | Two-input operator and lower-level extension trait. |
| `branch.rs` | Predicate branching and `Result` success/error splitting. |
| `broadcast.rs` | Distribution to every target worker. |
| `concat.rs` | Merging compatible timestamped streams. |
| `delay.rs` | Record/batch timestamp-delay operators. |
| `exchange.rs` | Hash-based worker redistribution. |
| `feedback.rs` | Nested timestamp entry/exit and feedback-loop connections. |
| `gather.rs` | Gathering records to worker zero with a single-worker target stage. |
| `input.rs` | Timestamped input events and vector/channel input adapters. |
| `output.rs` | Output events, streams, and sender handles. |
| `inspect.rs` | Pass-through observation operators. |
| `probe.rs` | Lower-level progress probe, distinct from the builder/runtime probe. |
| `rebalance.rs` | Round-robin worker redistribution. |
| `pipeline_tests.rs` | Unit tests composing lower-level operators. |

## For AI Agents

### Working In This Directory

- Trace the caller before editing. Builder combinators are in
  `..\dataflow_builder.rs`; channel-connected execution is in
  `..\wired_operators.rs`. Update the path that actually runs the feature.
- Input handles can be temporarily empty. Use exhaustion/done state rather
  than treating `next() == None` as permanent completion.
- Output sessions buffer records and flush a nonempty batch when dropped.
  Preserve timestamps and batch ownership when changing session behavior.
- Buffered notification operators must call `NotifyContext::notify_at(time)`
  to hold output progress while waiting. Drain ready notifications and emit
  their buffered output; ignoring them retains capabilities and stalls
  downstream frontiers.
- `notify_at` deduplicates capability holds by timestamp;
  `next_notification` releases holds for the returned time. Keep capability
  release, output delivery, and executor message accounting consistent,
  including under backpressure.
- Use timestamp `PartialOrder` for progress decisions. Nested `Product`
  timestamps are componentwise ordered for progress; Rust `Ord` is not a
  substitute.
- Preserve metadata and timestamps through transforms and branching.
  Repartition operators also affect stage construction; do not change their
  routing independently of graph/factory metadata.
- Keep the lower-level probe API distinct from `..\probe.rs`, which serves
  builder/runtime probes. Do not assume their handles are interchangeable.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib dataflow::operators::
cargo test -p instancy --all-features --test progress_tracking --test feedback_loops
```

Add focused composition coverage for the affected operator. For notification
or redistribution changes, include the corresponding public builder and
multi-worker suites, including tiny-channel backpressure and closed-input
cases. Check the no-default feature configuration when changing distribution
bounds.

### Common Patterns

User logic consumes timestamped batches and emits through an `OutputHandle`.
State belongs to an operator instance, not shared graph-probing closures.
Frontier notifications finalize buffered timestamps; queue emptiness alone
does not prove that no more data can arrive.

## Dependencies

### Internal

Parent dataflow graph/stream types, factories, and wired operators;
`channels` for delivery; `progress` for timestamps, capabilities, and
notifications; `..\..\order.rs` for partial-order semantics.

### External

Primarily standard Rust collections, closures, ownership, and synchronization.
Async channel adapters use Tokio through the surrounding dataflow APIs.

<!-- MANUAL: Preserve operator-maintainer notes below this line. -->
