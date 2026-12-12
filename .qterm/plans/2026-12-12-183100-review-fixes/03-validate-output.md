# 03 | Validate the settled workflow and documentation output

Status: done
Phase: validate
Kind: verification

Master: [master.md](master.md)
Prerequisites: [01-consolidate-harness-ci.md](01-consolidate-harness-ci.md), [02-align-documentation.md](02-align-documentation.md)

## Objective

Prove the changed CI pipeline retains real output and propagates failures, and the edited recipes compile against the current library.

## Files and context

Read the final `.github\workflows\ci.yml`, `README.md`, and `docs\cookbook.md`.
Use existing tools and Cargo caches from the workspace root. Any private validation helpers belong in the session workspace and must be cleaned up.

## Actions

- [x] Parse workflow YAML, check duplicate keys and preserved jobs/selectors, and verify the README's artifact paths.
- [x] Execute the actual extracted test pipeline with controlled success and failure commands; assert stdout/stderr retention and exact nonzero exit propagation.
- [x] Run `cargo nextest run -p instancy-integration --profile ci --no-tests fail` with warnings denied and the existing `protoc` compiler; inspect actual node cleanup.
- [x] Run `cargo clippy -p instancy-integration --all-targets -- -D warnings`, `cargo fmt --all -- --check`, and `git diff --check`.
- [x] Compile all four final async cookbook recipes against built dependencies with `rustc -Dwarnings`.
- [x] Record real results and clean private test artifacts.

## Acceptance criteria

Required checks pass against settled edits. The pipeline control proves both output streams reach the log and a failed test command is not converted into success. The actual harness command passes, leaves no owned child nodes, and all four edited recipes compile. Any failed or unavailable check remains explicit and must be resolved before completion.

## Checks and results

Set `$env:RUSTFLAGS = '-Dwarnings'` in the same PowerShell process as Cargo. Use the existing `%USERPROFILE%\.local\protoc\bin\protoc.exe` via `PROTOC` when needed. No dependency manifest changes or installations are authorized. Do not infer live GitHub Actions success from local validation.

Passed: existing `js-yaml` parser accepted the final YAML and checked duplicate keys; all unaffected jobs and setup steps equal baseline; exactly one harness test job remains; artifact names match README. Executing the actual extracted Bash pipeline with controlled commands retained both output streams and preserved exit statuses 0 and 23. Harness Clippy, workspace formatting, and `git diff --check` passed. All four extracted async cookbook snippets compiled with `rustc -Dwarnings`; only dead-code/unused-variable warnings from intentional placeholder helpers were allowed.

The exact final workflow pipeline then ran under Git Bash with warnings denied, existing `PROTOC`, backtraces, and a session-local trace destination: 113 tests passed, one intentionally ignored long campaign skipped. Nextest run ID: `4fee7d7a-b45f-4b79-9084-299a3f1d0b6c`. Its actual `integration-tests.log` contained the complete success summary and was 12,808 bytes. No test-node process remained for the validated binary. No progress trace directory was emitted by this successful run. The root log, generated snippet metadata/source directories, and private helper were cleaned up. Live GitHub Actions was not triggered.

## Retrospective

- Outcome: done but there were issues.
- Evidence: YAML/preserved-job checks, exact pipeline exit-0/exit-23 controls, all four snippet compilations, actual 113-test nextest run, harness Clippy, formatting, whitespace, output-log inspection, and node cleanup all passed.
- Issues: The private helper's first workflow and harness launches failed before execution because PyYAML was absent. The repository code did not fail.
- Blockers and why: None.
- Unblock attempts and results: Used the already-installed `js-yaml` dependency instead of installing a package; both failed objectives passed on execution 2 of 3. The checkpoint preserves the failed launches and remedies.
- Possible solutions or investigation avenues: Independent verification in step 04; live remote CI remains outside authorization, not a local acceptance requirement.
- Improvements for next time: Reuse installed parser tooling rather than assume optional Python packages exist.
