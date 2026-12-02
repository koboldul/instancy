<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Cross-process integration harness

## Purpose

Unpublished edition-2021 Rust crate for exercising instancy across child node
processes. A `TestCoordinator` controls node processes, while a `DataflowAgent`
actor in each node hosts an instancy runtime and predefined test dataflows.

## Key Files

| File | Description |
|------|-------------|
| `Cargo.toml` | Harness dependencies and the `instancy-test-node` binary target. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [src](src/AGENTS.md) | Coordinator, node actor, protocol, fixtures, and test-node entry point. |
| [tests](tests/AGENTS.md) | Cross-process correctness, failure, and scaling scenarios. |

## For AI Agents

### Working In This Directory

- Keep this crate unpublished and separate from the public library API.
- Treat coordinator commands, serialized protocol types, node actor handling,
  and predefined dataflow builders as one contract.
- Preserve process cleanup, bounded waits, and error visibility in test helpers.
  In-process library tests belong in `instancy\tests`.
- Run commands from the workspace root. The harness enables the library's
  `transport` and `bincode-codec` features.

### Testing Requirements

```powershell
cargo test -p instancy-integration
```

The coordinator builds and launches `instancy-test-node`; inspect its current
build and binary-discovery logic before changing build profiles, environment
requirements, or Cargo target directories. The library-only CI workflow does
not execute this harness.

### Common Patterns

Use the existing coordinator, protocol, and `test_helpers` rather than introducing
a parallel process-control path. Predefined dataflow kinds are shared by the
coordinator and child nodes.

## Dependencies

### Internal

Path dependency on the sibling `instancy` library with transport and bincode
codec support.

### External

dactor, dactor-ractor, and ractor implement actors; Tokio drives async orchestration.
serde/bincode/serde_json supply serialization; clap configures the node binary;
tracing and tracing-subscriber provide diagnostics.

<!-- MANUAL: Preserve harness-maintainer notes below this line. -->
