# Resolve the four CI and documentation review findings

Execution budget: uncapped
Learning wiki: disabled

## Goal and scope

- Goal: one cross-process CI job with real retained diagnostics, accurate harness documentation, and explicit output-registration error handling in the async cookbook recipes.
- Scope: `.github\workflows\ci.yml`, the harness section of `README.md`, the Async Integration section of `docs\cookbook.md`, and this plan.
- Non-goals: library or harness runtime changes; other cookbook API modernization; running expensive unrelated model checks; changing other CI jobs; commit, push, installation, publication, or deployment.
- Decisions: the user approved fixing all four review findings. `start_implementation=true`. Keep the existing pinned-toolchain `integration` job and cargo-nextest profile. Capture its combined test output in `integration-tests.log` and upload that file plus generated `integration-traces` on failure as `cross-process-diagnostics`. A dashboard was offered but not requested.
- Baseline: project `D:\repos\ms\.wt-instancy\dev`, branch `fix/progress-finality-checks`, HEAD `ad5f7ab4c02df62e4eb202bbf04e8d2ba5f17b51`. Fetch succeeded; branch matches its upstream; worktree initially clean. Preserve any subsequent unrelated work.
- Findings and relevant paths: `.github\workflows\ci.yml` duplicates the harness job and references unproduced `integration-logs`; `README.md` describes removed disk logging; `docs\cookbook.md` discards `Pipe::output()` results in four adjacent async-source recipes. `instancy-integration\src\coordinator.rs` continuously drains child pipes into bounded per-node memory and prints those logs on panic. The earlier unpinned-compiler and post-panic oracle concerns were disproved and are excluded.
- Verification correction: the first independent pass found two README overclaims: automatic node-log dumps require coordinator unwinding, and an early job failure can precede creation of either artifact path. Preserve the completed implementation/validation history; steps 05 and 06 correct these claims and carry final acceptance. The initial FAIL is not a successful final verdict.

## Shared requirements and boundaries

- Instructions: root `AGENTS.md`, `.github\copilot-instructions.md`, `.github\AGENTS.md`, `.github\workflows\AGENTS.md`, and `docs\AGENTS.md`. The current workflow and `rust-toolchain.toml` define the active CI/toolchain contract; do not restore obsolete job layouts described in older guidance.
- Constraints and risks: preserve the remaining jobs, package selectors, feature selectors, warnings-as-errors, nextest pin, and `protoc` installation. Piping through `tee` must preserve the test command's nonzero exit. Progress trace files exist only when emitted; do not promise per-node disk logs.
- Local Python route: `python3` is a Windows Store alias. Use the existing registered interpreter at `C:\Users\bogdancostea\AppData\Local\Programs\Python\Python313\python.exe` for the skill's Python 3 helper commands; do not install or change global aliases.
- Authorization: edit the scoped files and plan; run ordinary local checks and a read-only independent verifier. Do not commit, push, install tools, trigger remote CI, or launch a dashboard without authorization.
- Overall acceptance: no duplicate cross-process test job or dead log-directory variable; failing test output is retained without hiding failure; README matches the final logger and artifacts; all four async cookbook recipes handle output-registration errors; independent verification has no unresolved in-scope findings.
- Overall validation: validate this plan before work and at closeout; parse the workflow and check its preserved structure; execute its actual test pipeline with controlled success and failure commands; run the unchanged harness nextest command and harness Clippy with warnings denied; compile the four final async cookbook snippets against built dependencies; check the patch and obtain independent review. These are planned checks, not claims that the edited output has already passed.

## Steps

| Index | Step | Phase | Depends on | Status |
| --- | --- | --- | --- | --- |
| 01 | [01-consolidate-harness-ci.md](01-consolidate-harness-ci.md) | ci-fix | None | done |
| 02 | [02-align-documentation.md](02-align-documentation.md) | docs-fix | None | done |
| 03 | [03-validate-output.md](03-validate-output.md) | validate | 01, 02 | done |
| 04 | [04-independent-verification.md](04-independent-verification.md) | review | 03 | done |
| 05 | [05-qualify-diagnostic-conditions.md](05-qualify-diagnostic-conditions.md) | docs-correction | 04 | done |
| 06 | [06-final-verification.md](06-final-verification.md) | final-review | 05 | done |

## Dependency graph

```mermaid
flowchart TD
    step01["01 | 01-consolidate-harness-ci.md | done"]
    step02["02 | 02-align-documentation.md | done"]
    step03["03 | 03-validate-output.md | done"]
    step04["04 | 04-independent-verification.md | done"]
    step05["05 | 05-qualify-diagnostic-conditions.md | done"]
    step06["06 | 06-final-verification.md | done"]
    step01 --> step03
    step02 --> step03
    step03 --> step04
    step04 --> step05
    step05 --> step06
    style step01 fill:#dcfce7,stroke:#16a34a,color:#14532d
    style step02 fill:#dcfce7,stroke:#16a34a,color:#14532d
    style step03 fill:#dcfce7,stroke:#16a34a,color:#14532d
    style step04 fill:#dcfce7,stroke:#16a34a,color:#14532d
    style step05 fill:#dcfce7,stroke:#16a34a,color:#14532d
    style step06 fill:#dcfce7,stroke:#16a34a,color:#14532d
```

## Tracking rules

- Use `python3 C:\Users\bogdancostea\.copilot\skills\auto-kan\scripts\update-status.py <absolute-master-path> <step-id> '<status>'` for every transition. Allowed statuses are `not started`, `in progress`, `needs human`, and `done`. Start only when actual prerequisites are done.
- The coordinator alone updates Actions, retrospectives, checkpoints, and statuses. Check Actions only from actual results. Keep unfinished unblocked work `in progress`.
- Mark steps done only when their acceptance criteria and relevant checks are satisfied. Never label failed or unrun checks as passed. Independent review follows settled implementation and local validation.
- The tracking helper requires the exact completed retrospective Outcome `done perfectly` or `done but there were issues`; put the factual result in Evidence and Issues rather than substituting a different Outcome label.
- The implementation steps have disjoint owned paths and no prerequisite between them. The coordinator may perform this small work directly. Serialize tracking writes and overlapping resources.
- Run `validate-plan.py` before scheduling, after plan/tracking changes, and before closeout. Use helper recovery for an interrupted tracking transaction; never delete a live tracking lock.
- Investigate concrete failures under the skill retry policy. Preserve useful work and the default three total executions per failed action, recording counts and owners in a phase checkpoint before retry. Use `needs human` only for a specific necessary human decision or prerequisite.
- Preserve completed work and useful history if correcting an unfinished step. Respect pauses and authorization boundaries. No managed controller, receipts, cryptographic proofs, or host admission is required.
- Finish by reporting this master path, actual checks, any blockers, and the complete uncommitted branch state. No automatic commit, push, installation, publication, or deployment.

## Result

All four approved findings are fixed. The same independent verifier returned final PASS on original review execution 2 of 3; both initial README findings are resolved. Local validation passed: 113 harness tests with one intentional skip, four async recipe compilations, exact pipeline success/failure controls, preserved workflow structure, harness Clippy, formatting, and whitespace checks.

All six steps were completed using the status helper. Final fetch confirmed the branch matches its upstream at `ad5f7ab` (ahead/behind `0 0`). The three scoped tracked files and this plan folder remain intentionally uncommitted; nothing was staged, committed, or pushed. Live GitHub CI was not triggered. No blockers remain.
