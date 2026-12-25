# src/mcp_harness/

Map of the source code. Each package has its own `AGENTS.md` with what it is for
and its rules. Read it before you edit the package.

| Path | What it does | Guide |
|---|---|---|
| `contract/` | The shared MCP contract: the result schema, event payloads, tool, event and health names, the health probe, and the helpers both sides use to build and validate them | `src/mcp_harness/contract/AGENTS.md` |
| `contract/upstream/` | Typed entry points to third-party APIs whose own signatures carry unknown types; the only place basedpyright allows them | `src/mcp_harness/contract/upstream/AGENTS.md` |
| `telemetry.py` | Logfire configuration and the expected-outcome span processor shared by every service entry point | this file |
| `client/` | HTTP service: turns posted text into MCP Tasks, follows them to their end and streams their outcomes | `src/mcp_harness/client/AGENTS.md` |
| `mcp_server/` | The MCP server: task tools, events and the skills | `src/mcp_harness/mcp_server/AGENTS.md` |
| `server_agent/` | The event agent: processes each created task with a skill it selects, or with the skill of the step the work names | `src/mcp_harness/server_agent/AGENTS.md` |

## Dependency rule

`pyproject.toml` is the source of truth, and `make check` runs it.

- **`contract` and `telemetry` import nothing from this package.**
- **A service imports only `contract` and `telemetry`.** `client`,
  `mcp_server` and `server_agent` never import each other; they meet over MCP.
- **Each service installs only its own dependencies.** Its extra in
  `pyproject.toml` and its Dockerfile under `docker/` list what it needs, so a
  module never imports a library another service's extra provides.
- **Each service runs as `python -m mcp_harness.<service>`** and is one Compose
  service in `compose.yaml`.

## Shared modules

- **The contract is the only place that names a tool or event.** Both
  sides build arguments and validate results through it, so a wire change is
  one change.
- **A skill is named by the frontmatter the server publishes it with**, under
  `src/mcp_harness/mcp_server/skills/`; no package names one, except that the
  contract names the skill of a translation step by the name of the step.
- **Task and event payload schemas live in the contract**, strictly typed.
- **Every entry point configures telemetry first**, through `telemetry.py`, and
  sends to Logfire only when a token is present.
- **Environment variables are read at the entry point or in the package's own
  settings module**, and a bad value stops the process with a message that
  names the variable.

## Errors

- **A failed event-agent run is one error.** Only the event agent records it
  as an error; a timeout, cancel, restart, shutdown or lost task records no
  error in any service.

Tests mirror this tree under `tests/unit/` (`tests/unit/AGENTS.md`).
