# 02 | Align harness documentation and async output error handling

Status: done
Phase: docs-fix
Kind: implementation

Master: [master.md](master.md)
Prerequisites: None

## Objective

Describe the actual harness logger and agreed CI artifact contract, and stop discarding fallible output-registration results in the affected async recipes.

## Files and context

Owned files: `README.md` and the Async Integration section of `docs\cookbook.md`.
Sources of truth: `instancy-integration\src\coordinator.rs`, `instancy\src\dataflow\dataflow_builder.rs`, and the final workflow contract specified in master.

## Actions

- [x] Replace README claims about per-node disk files and `INSTANCY_INTEGRATION_LOG_DIR` with bounded in-memory logs included in failure output.
- [x] Describe binary discovery in the active Cargo target/profile and the single nextest CI job's actual log/trace artifact.
- [x] Handle `Pipe::output()` errors explicitly in all four Async Integration recipes, including the reviewed spawned-task example.
- [x] Inspect documentation changes against the source signatures and the agreed CI paths.

## Acceptance criteria

README no longer promises a nonexistent log directory or exclusive use of `CARGO_BIN_EXE_instancy-test-node`. Existing local Cargo commands remain valid. All four async recipes handle output-registration failure explicitly without changing source-task behavior. Other cookbook sections remain out of scope.

## Checks and results

Read the final snippets and relevant implementation signatures. Extract and compile the four changed snippets with warnings denied in [03-validate-output.md](03-validate-output.md), since standalone Markdown examples are not covered by normal rustdoc tests.

The README changes were checked against `TestCoordinator::node_binary`, `drain_log`, and the panic-time log dump. The cookbook changes explicitly handle the `Result<OutputPort<T, D>>` returned by `Pipe::output`, using descriptive `expect` messages. Only the four async recipes changed.

## Retrospective

- Outcome: done perfectly.
- Evidence: Inspected the full documentation diff and current coordinator/output signatures; no dead log-directory claim remains in README.
- Issues: No implementation issue found; final snippet compilation belongs to step 03.
- Blockers and why: None.
- Unblock attempts and results: No implementation retry was needed.
- Possible solutions or investigation avenues: Compile the extracted final snippets and check README artifact names during step 03.
- Improvements for next time: Sweep adjacent recipes for the same fallible-API mistake instead of fixing only the reported line.
