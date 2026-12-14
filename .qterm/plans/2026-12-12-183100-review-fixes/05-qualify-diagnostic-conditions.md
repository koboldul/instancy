# 05 | Qualify the README diagnostic conditions

Status: done
Phase: docs-correction
Kind: implementation

Master: [master.md](master.md)
Prerequisites: [04-independent-verification.md](04-independent-verification.md)

## Objective

Resolve the two precise README overclaims found by the first independent review without changing the validated workflow or runtime.

## Files and context

Owned file: the cross-process harness section of `README.md`.
Sources: `TestCoordinator::drop` in `instancy-integration\src\coordinator.rs` and the `integration` job in `.github\workflows\ci.yml`.

## Actions

- [x] State that node-log dumping occurs when the coordinator unwinds after a panic; forced termination may prevent it.
- [x] State that CI uploads only produced test logs/traces and an early failure may leave neither path.
- [x] Check the corrected prose against the actual conditions and run `git diff --check`.

## Acceptance criteria

Neither claim promises diagnostics on every failure. The descriptions of bounded in-memory logging, the single nextest job, and actual artifact names remain correct. Only README prose changes.

## Checks and results

Read the relevant `Drop` condition and workflow step ordering. Check the README diff and artifact names. Documentation-only qualification does not require rerunning the unchanged harness, pipeline, or cookbook compilations.

Confirmed `TestCoordinator::drop` prints node buffers only while `std::thread::panicking()` is true. README now explicitly limits automatic dumps to panic unwinding and warns that forced termination can prevent them. README describes the test-step log separately, promises upload only for produced paths, and explains early failure can leave both absent. Workflow setup and Clippy precede the test/logging step and the upload ignores missing paths. The final README diff and `git diff --check` passed. No workflow, runtime, cookbook, or test implementation changed during this correction.

## Retrospective

- Outcome: done perfectly.
- Evidence: Both README claims now state the verified source conditions; the read-back and whitespace checks passed.
- Issues: None remaining in the accepted correction scope before independent reassessment.
- Blockers and why: None.
- Unblock attempts and results: Applied one bounded prose correction after reading the actual panic and artifact conditions; no failed correction execution.
- Possible solutions or investigation avenues: Same-agent independent reassessment in step 06 under the original review allowance.
- Improvements for next time: Qualify failure diagnostics by the point of failure and whether destructors execute.
