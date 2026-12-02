<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-10-14 | Updated: 2026-10-14 -->

# Local Qterm hooks

## Purpose

Local agent integration that forwards stop and selected notification events to
a Qterm listener on the loopback interface. This is developer-tool configuration,
not a runtime component or GitHub Actions workflow.

## Key Files

| File | Description |
|------|-------------|
| `qterm-hooks.json` | Event matchers, Bash/PowerShell callbacks, timeouts, and transport/schema identifiers. |

## For AI Agents

### Working In This Directory

- Preserve both shell implementations and the event payload read from standard
  input. The PowerShell callback hands the payload to a background process via
  a temporary UTF-8 file.
- Keep the listener on `127.0.0.1`. Port, block ID, and authentication headers
  come from Qterm environment variables; never replace them with checked-in
  values or log the local secret.
- The notification matcher is limited to `permission_prompt|elicitation_dialog`.
  Do not broaden the events or change timeout/transport behavior incidentally.
- Do not execute these callbacks merely to inspect the repository; execution
  sends local agent-state events.

### Testing Requirements

Parse JSON without invoking hooks:

```powershell
Get-Content -Raw .github\hooks\qterm-hooks.json | ConvertFrom-Json | Out-Null
```

For behavioral changes, verify each shell against a deliberately configured
local Qterm listener. JSON parsing alone does not test event delivery.

### Common Patterns

Each hook is a `command` with a two-second hook timeout. The PowerShell worker
uses a bounded HTTP request and removes its temporary file in `finally`.

## Dependencies

### Internal

No dependency on instancy library code or CI. Parent repository instructions
remain in `.github\copilot-instructions.md`.

### External

Qterm supplies the local listener and environment. Bash uses curl; PowerShell
uses `pwsh`, `Start-Process`, and `Invoke-RestMethod`.

<!-- MANUAL: Preserve local-tooling notes below this line. -->
