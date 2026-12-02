<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# instancy library crate

## Purpose

Published Rust library for timestamped streaming dataflows with local,
multi-worker, staged, and distributed execution. This crate owns the public API
and runtime; the sibling integration crate only supplies process-level tests.

## Key Files

| File | Description |
|------|-------------|
| `Cargo.toml` | Package metadata, features, dependencies, examples, and Criterion targets. |
| `LICENSE` | Library license and attribution. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [src](src/AGENTS.md) | Library implementation and inline unit tests. |
| [tests](tests/AGENTS.md) | Library integration, runtime, and cluster tests. |
| [examples](examples/AGENTS.md) | Runnable demonstrations of the public API. |
| [benches](benches/AGENTS.md) | Criterion performance and stress workloads. |

## For AI Agents

### Working In This Directory

- Run Cargo from the workspace root with `-p instancy`, not from an unrelated
  directory or with an unqualified workspace-wide command.
- Preserve edition 2024 and the declared Rust 1.85 minimum. Public exports are
  centralized in `src\lib.rs`.
- Keep `transport` and non-transport implementations consistent. With transport
  enabled, exchanged timestamps and payloads need `ExchangeData`, including
  local multi-worker distribution.
- Default features are `tracing` and `transport`. `bincode-codec` adds serde and
  bincode support; `chrome-trace` adds JSON trace export; `test-utils` exposes
  `SimpleRuntime`. Do not make optional dependencies unconditional.
- Consult the closest source guide before changing scheduling, progress, or
  communication semantics.

### Testing Requirements

Use the root guide's check, Clippy, formatting, example-build, and test commands.
Run focused tests first, for example:

```powershell
cargo test -p instancy --all-features --test progress_tracking
cargo test -p instancy --no-default-features --features tracing
```

Public documentation changes must preserve rustdoc links. New examples and
benchmarks must have the appropriate manifest feature requirements.

### Common Patterns

Graph construction is separate from materialization and execution. Pipeline
operators, cross-worker channels, and progress metadata must describe the same
edges. Runtime configuration is instance-owned rather than global.

## Dependencies

### Internal

User and design documentation lives in `docs` at workspace level.
`instancy-integration` consumes this crate for cross-process scenarios.

### External

Tokio/tokio-util, crossbeam-deque/crossbeam-utils, thiserror, and uuid form the
core infrastructure. Optional features add tracing, crc32fast, serde, bincode,
and serde_json. Criterion and timely-dataflow are development dependencies for
benchmarks, not library runtime dependencies.

<!-- MANUAL: Preserve library-maintainer notes below this line. -->
