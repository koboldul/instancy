<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Documentation

## Purpose

Handwritten usage, API, design, and performance documentation for instancy.
Separate instructions for using the library from implementation explanations,
design proposals, and measurements made under specific benchmark conditions.

## Key Files

| File | Description |
|------|-------------|
| `cookbook.md` | Practical dataflow recipes. |
| `benchmark-results.md` | Recorded performance comparisons and methodology. |
| `stress-testing.md` | Long-running stress scenarios and execution instructions. |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| [guide](guide/AGENTS.md) | User-facing tutorials and operational usage. |
| [design](design/AGENTS.md) | Architecture, implementation details, and trade-offs. |
| [reference](reference/AGENTS.md) | Handwritten API reference. |

## For AI Agents

### Working In This Directory

- Verify public signatures and re-exports in `instancy\src\lib.rs` and their
  implementations before adding code snippets. Existing prose can lag source.
- Keep usage instructions aligned with current examples and tests. Distinguish
  implemented behavior from proposals in design documents.
- Keep links relative and update the relevant index when adding a page.
- Preserve the workload, feature configuration, and measurement context of
  benchmark results; do not present recorded numbers as universal guarantees.

### Testing Requirements

Check Markdown links, referenced files, command selectors, and feature gates.
For changed Rust API documentation, use the root guide's rustdoc and doctest
commands. Standalone Markdown snippets are not automatically covered by rustdoc;
cross-check them against runnable examples.

### Common Patterns

`guide\README.md` is the usage index; `design\README.md` is the design index.
`reference\api.md` is handwritten, not generated API output.

## Dependencies

### Internal

`instancy\src`, `instancy\examples`, `instancy\tests`, and `instancy\benches`
provide implementation and executable evidence. The process harness is under
`instancy-integration`.

### External

Markdown rendering and Rust documentation tooling; no separate documentation
site build is configured in the workspace manifest.

<!-- MANUAL: Preserve documentation-maintainer notes below this line. -->
