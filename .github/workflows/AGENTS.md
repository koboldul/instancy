<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# GitHub Actions workflows

## Purpose

Automated library checks for pushes and pull requests targeting `main`.
The workflow runs on Ubuntu with stable Rust and deliberately selects the
`instancy` package rather than the cross-process harness.

## Key Files

| File | Description |
|------|-------------|
| `ci.yml` | Check/Clippy/example-build, tests, documentation, and formatting jobs. |

## For AI Agents

### Working In This Directory

- Preserve the four job boundaries: `check`, `test`, `doc`, and `format`.
- Keep explicit package and feature selectors. A workspace-wide replacement
  would introduce harness prerequisites that the current workflow does not set up.
- CI sets `RUSTFLAGS=-Dwarnings`; the documentation step also sets
  `RUSTDOCFLAGS=-Dwarnings`.
- Stable tooling supplies Clippy and rustfmt where needed. Keep contributor
  commands in the root guide and `..\copilot-instructions.md` aligned with changes.

### Testing Requirements

Check YAML structure, action inputs, triggers, and every changed Cargo command.
The current commands, run from the workspace root, are:

```powershell
$env:RUSTFLAGS = '-Dwarnings'
cargo check -p instancy --all-features
cargo clippy -p instancy --all-features --lib --tests -- -D warnings
cargo build -p instancy --examples --all-features
cargo test -p instancy --lib --all-features -- --test-threads=4
cargo test -p instancy --tests --all-features -- --test-threads=4
cargo test -p instancy --doc --all-features
$env:RUSTDOCFLAGS = '-Dwarnings'
cargo doc -p instancy --all-features --no-deps
cargo fmt -p instancy -- --check
```

### Common Patterns

Jobs independently check out the repository and install stable Rust. Build,
test, and documentation jobs use `Swatinem/rust-cache`; formatting does not
require compiled artifacts.

## Dependencies

### Internal

Workspace `Cargo.toml`, `Cargo.lock`, and `instancy\Cargo.toml` define the checked
package and enabled features.

### External

GitHub-hosted Ubuntu runners, `actions/checkout`, `dtolnay/rust-toolchain`,
and `Swatinem/rust-cache`.

<!-- MANUAL: Preserve CI-maintainer notes below this line. -->
