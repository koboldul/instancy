# 01 | Consolidate cross-process CI and retain actual diagnostics

Status: done
Phase: ci-fix
Kind: implementation

Master: [master.md](master.md)
Prerequisites: None

## Objective

Keep one cross-process job and make its failure artifact contain files the run actually produces without masking a test failure.

## Files and context

Owned file: `.github\workflows\ci.yml`.
Read the applicable root and workflow guidance. The existing `integration` job already installs the pinned Rust toolchain, `protoc`, and nextest, then runs harness Clippy and the full nextest profile.

## Actions

- [x] Remove the redundant `cross-process` job without changing other existing jobs.
- [x] Add a bounded job timeout, progress-trace destination, and backtraces to `integration`.
- [x] Capture combined nextest output in `integration-tests.log` using `tee` with `pipefail`.
- [x] Upload `integration-tests.log` and emitted `integration-traces` on failure as `cross-process-diagnostics`; remove the dead log-directory contract.

## Acceptance criteria

Exactly one full cross-process test job remains. Its normal test selector, nextest version/profile, `protoc` prerequisite, and Clippy command are preserved. A failing command remains failed through the log pipeline. Artifact paths correspond to the output log and trace destination.

## Checks and results

Inspect the final diff and artifact paths here. Workflow parsing, controlled pipeline execution, and the real harness command run in [03-validate-output.md](03-validate-output.md) after both implementation steps settle.

The authored diff was inspected. Only the duplicate job was removed; additions are confined to `integration`. The existing test command and setup steps remain, with explicit `pipefail` and matching log/trace artifact paths. Runtime validation is owned by step 03.

## Retrospective

- Outcome: done but there were issues.
- Evidence: Inspected the complete workflow diff; no dead `INSTANCY_INTEGRATION_LOG_DIR`, `integration-logs`, or `cross-process` job remains in the workflow.
- Issues: No implementation issue found. The tracking helper rejected a descriptive Outcome label; it requires one of two exact completed labels. Final executable checks belong to step 03.
- Blockers and why: None.
- Unblock attempts and results: The registered Python interpreter validated the plan on execution 2 of 3. The first done transition was rejected before changing status; the Outcome label is corrected for a scoped second attempt. Details remain in the phase checkpoint.
- Possible solutions or investigation avenues: Step 03 will parse the workflow and exercise both pipeline exit paths and the actual harness.
- Improvements for next time: Keep diagnostic producers and artifact paths in the same CI job.
