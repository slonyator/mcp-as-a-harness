# contract

The one place both sides of the wire agree on: the result and event schemas, tool,
event and skill names, and the helpers that build and validate them.

## Rules

- **Only this package names a tool, event or skill**, and it validates what
  crosses the wire, so a wire change is one change.
- **Replacing a lost MCP session, resuming an event from its cursor and
  following a Task through an outage live here once.** A service supplies only
  what to do on each loss and when the session is gone for good: the client
  agent logs the lost connection and answers 503 or reports the task
  unreachable, the event agent exits.
- **It imports nothing else from `mcp_harness`.** The `[tool.tach]` section of
  `pyproject.toml` enforces it.
