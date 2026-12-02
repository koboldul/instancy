<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Scheduling

## Purpose

Per-worker FIFO activation dispatch, per-stage concurrency limits, message
batching policy, and configurable task ordering. This module supplies scheduling
primitives; cooperative executor task state and ready queues also live in
`..\executor_task.rs`.

## Key Files

| File | Description |
|------|-------------|
| `mod.rs` | Scheduling modules and dispatcher re-exports. |
| `task_scheduler.rs` | Worker queues, stage permits, ready dispatch, and completion bookkeeping. |
| `policy.rs` | Task metadata and FIFO, strict-priority, and priority-with-aging comparators. |
| `batching.rs` | Count/byte/time thresholds and batch accumulation. |

## For AI Agents

### Working In This Directory

- Keep one in-flight dispatched task per logical worker and FIFO ordering
  inside each worker queue. Stage permits independently limit concurrency.
- `ComputeTask::execute` releases its stage permit; `mark_completed` clears
  the worker's in-flight flag. Do not confuse these two completion actions.
- `SchedulePolicy::compare(a, b) == Ordering::Less` means `a` runs first.
  The executor registry reverses this ordering for its max-heap.
- The actual default is `RuntimeConfig::schedule_policy = None`, selecting
  a plain FIFO queue. Priority/aging policies are opt-in despite older comments
  or design prose calling aging the default.
- Keep scheduling metadata stable while heap entries are queued. Enqueue time
  is refreshed before insertion, not by mutating a live heap entry.
- Batching dispatches when any enabled count, byte, or time threshold is met.
  Preserve the elapsed-time path so low-volume traffic does not wait forever.
- Keep logical worker/stage identity distinct from physical pool threads.

### Testing Requirements

From the workspace root:

```powershell
cargo test -p instancy --all-features --lib scheduler::
cargo test -p instancy --all-features --test scheduler_policies --test multi_dataflow
```

For registry/pool integration, include their unit-test filters. Prefer
deterministic ordering/coordination assertions over narrow wall-clock
assumptions; preserve explicit completion timeouts in integration scenarios.

### Common Patterns

Atomic stage permits enforce concurrent-task limits while worker queues enforce
FIFO. No policy uses an O(1) FIFO ready queue; configured policies use a heap.
Batching coalesces message-triggered activation work rather than changing
timestamp progress semantics.

## Dependencies

### Internal

Worker activations and IDs, dataflow stage/dataflow IDs, runtime configuration,
`..\executor_task.rs`, the custom worker pool, and runtime errors.

### External

Standard collections, atomics, locks, and monotonic clocks.

<!-- MANUAL: Preserve scheduler-maintainer notes below this line. -->
