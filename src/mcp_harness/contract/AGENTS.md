# contract

The one place both sides of the wire agree on: task and event schemas, tool, event
and skill names, and the helpers that build and validate them.

## Rules

- **Only this package names a tool, event or skill**, and it validates what
  crosses the wire, so a wire change is one change.
- **It imports nothing else from `mcp_harness`.** `tach.toml` enforces it.
