# Integration test standards

The client agent app, the MCP server and the event agent run in one test process
over in-memory and local ASGI transports, with a fake model in place of the real
one. The tier proves the services work together the way `README.md` describes:
a posted sentence becomes an MCP Task, is processed with the skill, and its
outcome reaches the stream and the logs. It also proves each service's entry
point and how a running app behaves when its MCP server restarts. The real
Compose stack with a real model is one tier up, in `tests/e2e/`.

## Running

- `make check` runs this tier with the rest of pytest. It needs no Docker, no
  network and no key.
- A run never calls a real model: the shared autouse fixture in
  `tests/conftest.py` blocks it.

## Writing tests

- **Wire the services through the real entry points**, the app factory, the
  server factory and the consumer, never through a second construction.
- **Only the model and the clock are fake.** Tools, events, the skill and the
  HTTP API run for real.
- **Every test follows one task end to end** and asserts the ordered log lines
  and spans that task leaves, read through `tests/spans.py`.
- **Test files are named after the scenario they prove**, not after a `src/`
  module, so the mirror layout of `tests/unit/AGENTS.md` does not apply.
- **A test sits in the directory of the service it drives**, named after that
  service's package under `src/mcp_harness/`, and its file name does not
  repeat the directory. A test that follows one task through all three
  services sits at the tier root.
- **Every behavior that crosses a package or service boundary has an
  integration test here**, and its trace in Logfire is the evidence that the
  system did the right thing (`make test-telemetry`).
- **A green run carries no error record** except in a test that exists to
  prove an outage or a failing request. The last event stream of a test ends
  the way the server's shutdown ends it, not by a client disconnect.
- **Every wait has a timeout**, so a stuck stream fails the test instead of
  hanging it.
