# Instancy cross-process integration hardening

## Goal

Make `instancy-integration` runnable, strengthen its guarantees, and enforce it
in CI.

## Baseline

- The attempted suite run failed during compilation with 18 compiler errors;
  none of its 39 integration tests executed.
- The `dactor` dependency requires `protoc`. Supplying a session-local compiler
  exposed the Rust API compatibility errors.
- The coordinator hardcodes a Windows-specific `protoc.exe` path.
- The mid-dataflow crash test accepts a tolerant completion result that can
  represent a timeout.
- Some exchange assertions combine outputs without checking timestamps or
  destination workers.
- Existing CI does not build or run `instancy-integration`.

## Implementation plan

1. **Restore API compatibility.**
   Handle fallible input/output construction, supply `SpawnOptions`, and update
   error construction. Preserve error propagation; do not suppress failures.

2. **Make startup portable.**
   Remove the Windows-specific `protoc` path and nested Cargo builds. Pass
   Cargo's built node-binary path into the coordinator. Document prerequisites
   in existing documentation.

3. **Harden the harness.**
   Make timeouts fail explicitly. Ensure bounded outputs drain during
   execution. Kill and reap child processes on every exit path. Retain node
   diagnostics on failure.

4. **Strengthen assertions.**
   Verify exact records, multiplicities, timestamps, and destination workers.
   After crashes, require outcomes consistent with the documented cluster
   failure contract, not merely a successful coordinator call or tolerated
   timeout.

5. **Validate and fix.**
   Run all 39 tests, investigate every failure, and iterate without weakening
   assertions. Run formatting and Clippy. Exercise crash/concurrency cases
   repeatedly. Run relevant core regressions if runtime changes become
   necessary. Finish with independent verification.

6. **Add CI enforcement.**
   Install `protoc`, build the node binary, and run the complete integration
   crate in a dedicated Linux job. Bound execution time and retain failure
   diagnostics.

## Validation commands

```bash
cargo test -p instancy-integration -- --test-threads=2
cargo clippy -p instancy-integration --all-targets -- -D warnings
cargo fmt -p instancy-integration -- --check
```

## Acceptance criteria

- All 39 integration tests pass.
- No timeout counts as success.
- Routing and timestamp assertions are enforced.
- Child processes are cleaned up.
- Formatting and Clippy pass.
- Independent verification finds no unresolved in-scope issues.
- CI builds and runs the suite.
