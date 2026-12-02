<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Test node binary

## Purpose

Defines the private `instancy-test-node` child executable used by the
cross-process tests. It connects to a coordinator, announces its node ID,
creates one `DataflowAgent`, and forwards control commands until shutdown or
connection loss.

## Key Files

| File | Description |
|------|-------------|
| `instancy_test_node.rs` | Parses child-process arguments, establishes control TCP, hosts the actor, and runs the command loop. |

## Startup Contract

| Argument | Meaning |
|----------|---------|
| `--node-id <ID>` | Required unique node name used by topology and peer handshakes. |
| `--coordinator <HOST:PORT>` | Required coordinator control-listener address. |
| `--worker-threads <N>` | Instancy runtime thread count; defaults to `2`, though the coordinator passes it explicitly. |

Startup proceeds in this order:

1. Initialize tracing from `RUST_LOG`, with `instancy=info` added by default.
2. Connect to the coordinator TCP address or panic.
3. Send request ID `0` with `Response(Error { message: node_id })` as the
   required announcement.
4. Create a `RactorRuntime` and spawn `DataflowAgent` with the current Tokio
   handle and requested worker-thread count.
5. Read one framed command, ask the actor, and write one response at a time.

## For AI Agents

### Working In This Directory

- Keep this entry point thin. Peer setup, typed I/O, runtime ownership, and
  dataflow lifecycle belong in `..\node_actor.rs`.
- Preserve the CLI flag names and announcement encoding unless
  `TestCoordinator::start_asymmetric` changes in the same patch.
- The command loop is deliberately serial. Do not introduce response
  reordering without implementing request-ID correlation in the coordinator.
- `Shutdown` is dispatched to the actor, which stops the instancy runtime and
  returns `Error { message: "shutdown" }`; the binary writes that response and
  then exits.
- Clean EOF and control read/write failures end the loop. Actor send/reply
  failures panic, and there is no binary-side per-command timeout.
- The coordinator owns child cleanup. This executable is not a standalone
  service and does not discover peers or topology by itself.

### Testing Requirements

Run from the workspace root:

```powershell
cargo test -p instancy-integration
cargo test -p instancy-integration --test cross_process
```

Direct execution is not a useful smoke test without a live coordinator
listener. The tests build this target through the coordinator and expect the
debug executable at `target\debug\instancy-test-node.exe`.

The build helper overrides `PROTOC` with
`%USERPROFILE%\.local\protoc\bin\protoc.exe` and does not honor custom target
directories when locating the child. It always builds and launches a debug
child. Treat Windows and that protoc path as current constraints rather than
portable behavior. Repository CI does not run this binary's harness.

### Common Patterns

- Use buffered halves of one Tokio `TcpStream` for the control channel.
- Decode and encode messages only through `read_envelope` and `write_envelope`.
- Forward the original envelope to `HandleCommand` so its request ID is echoed.
- Check `Shutdown` before dispatch, but exit only after sending the actor reply.
- Keep the `RactorRuntime` alive for the actor's full command-loop lifetime.

## Dependencies

### Internal

Uses `node_actor::{DataflowAgent, DataflowAgentArgs, HandleCommand}` and all
wire helpers/types from `protocol`; the coordinator is the only intended
launcher.

### External

Clap parses arguments; Tokio provides runtime/TCP; dactor, dactor-ractor, and
ractor host the actor; tracing-subscriber configures diagnostics.

<!-- MANUAL: Preserve contributor-added notes below this line. -->
