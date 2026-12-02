<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# GitHub and agent configuration

## Purpose

Repository-wide Copilot instructions, GitHub Actions CI, and local Qterm hook
configuration. These files configure contributor tooling, not the dataflow
runtime.

## Key Files

| File | Description |
|------|-------------|
| `copilot-instructions.md` | Build commands, architecture, and contributor invariants for this workspace. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [hooks](hooks/AGENTS.md) | Local agent lifecycle and notification callbacks. |
| [workflows](workflows/AGENTS.md) | GitHub Actions checks for the library crate. |

## For AI Agents

### Working In This Directory

- Keep `copilot-instructions.md` factual and consistent with the root guide,
  manifests, public API, and CI workflow.
- Preserve local hook configuration when changing CI or repository guidance.
  Hook callbacks are unrelated to library execution and must not become CI
  prerequisites.
- Do not embed credentials or machine-specific secret values in configuration
  or documentation.

### Testing Requirements

For instruction-only changes, resolve every named path and compare commands
against `workflows\ci.yml` and the Cargo manifests. For workflow or hook changes,
follow the corresponding nested guide.

### Common Patterns

Library CI uses explicit `-p instancy` selectors and all-feature builds.
PowerShell environment assignments must be in the same session as Cargo commands.

## Dependencies

### Internal

Workspace and crate manifests, `instancy\src` implementations, and the documentation
under `docs` are the evidence for contributor instructions.

### External

GitHub Actions runs CI. Copilot consumes repository instructions; Qterm consumes
the hook configuration.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
