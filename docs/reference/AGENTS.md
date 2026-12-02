<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# API Reference

## Purpose

Handwritten, navigable summaries of instancy's public API. This directory is a
companion to generated rustdoc, not generated output, so every listed type,
method, signature, default, and feature gate must be checked against source.

## Key Files

| File | Description |
|------|-------------|
| [api.md](api.md) | Runtime, scheduling, construction, operators, I/O, progress, cluster, serialization, cancellation, and error API inventory. |

## For AI Agents

### Working In This Directory

- Start with `..\..\instancy\src\lib.rs` to determine top-level exports, then
  inspect the defining module for full signatures and feature attributes.
- Do not infer APIs from `..\design` or old examples. Remove or qualify members
  that are proposed, private, renamed, or available only behind a feature.
- Preserve important current constraints: `input()` and `output()` return
  `Result`, `SimpleRuntime` requires `test-utils`, and default
  `SpawnOptions` enables per-stage and auto parallelism.
- Document `spawn_cluster_async` as the async cluster entry point; the sync
  wrapper invokes Tokio `Handle::block_on`.
- Distinguish timestamp progress order from Rust sorting order:
  `Product::less_equal` is componentwise and `Product::cmp` is lexicographic.
- Keep default-feature statements aligned with `..\..\instancy\Cargo.toml`:
  `tracing` and `transport` are default; `bincode-codec`, `chrome-trace`, and
  `test-utils` are optional.

### Testing Requirements

- Validate all local links and named source paths after every edit.
- Run the root `AGENTS.md` doctest and rustdoc checks when Rust API prose or
  examples change; the crate denies broken rustdoc intra-doc links.
- Compile each changed standalone example in a real example/test target when it
  is not a rustdoc doctest. Do not assume a Markdown fence is executable.
- Compare defaults and method lists directly with their impl blocks, and check
  both `transport` and non-transport definitions for feature-dependent APIs.
- Guide-only hierarchy updates need path and factual validation, not a runtime build.

### Common Patterns

- Organize entries by runtime/scheduling, construction/operators, I/O/progress,
  networking/serialization, then cancellation/errors.
- Give the public path, purpose, important methods or fields, defaults, feature
  gate, and links to the matching tutorial; avoid duplicating implementation detail.
- Prefer a short verified example over an exhaustive untested snippet.
- Use slash-separated URLs in Markdown links and Windows backslash paths when
  naming files for local commands or source inspection.

## Dependencies

### Internal

- `..\..\instancy\src\lib.rs` is the export boundary.
- `..\..\instancy\src\runtime.rs`, `..\..\instancy\src\dataflow`,
  `..\..\instancy\src\execute.rs`, `..\..\instancy\src\progress`,
  `..\..\instancy\src\communication`, and `..\..\instancy\src\error.rs`
  define the documented API groups.
- `..\guide` supplies tutorials, `..\cookbook.md` supplies recipes, and
  `..\..\instancy\examples` plus `..\..\instancy\tests` provide usage evidence.

### External

Rustdoc and Cargo are the validation tools. Public signatures may expose Tokio
I/O types and tokio-util cancellation types; serialization and tracing APIs vary
with enabled Cargo features.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
