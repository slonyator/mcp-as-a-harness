# End-to-end test standards

These tests start the real Docker Compose stack in a throwaway project, post to
the real client API and check what the three services do with a real model:
the streamed and stored task, the summary, the three keywords and the timer task,
plus the behavior across a restart of the MCP server.

**They are opt-in and paid.** `make check` never runs them.

## Running

- `make e2e` is the only run that proves the tier passed. It sets the flag that
  turns the tests on; run any other way, they skip.
- Docker must be installed and running.
- A `.env` in the repository root with a real model and its provider key is
  required (`.env.example` lists the variables); without one the tests skip.
  A git worktree needs its own `.env` or a symlink to the main checkout's.
- Each module starts its own Compose project on free loopback ports and removes
  it and its local images afterwards, so no running stack is touched.

## Writing tests

- **The stack comes from the module fixture** in `tests/e2e/conftest.py`; a test
  never starts a second one.
- **Talk to the services only over their public ports**, with the helpers next
  to the tests.
- **Wait on log lines and responses, with a timeout longer than the service's
  own retry**, never on a fixed sleep.
- **Assert on stable facts, not model wording.** A real model's summary varies;
  check its shape and the log sequence.
- **Leave nothing behind.** Teardown always removes the project, even when a
  test fails.
- **Test-only Compose changes live in `tests/e2e/compose.override.yaml`**, never
  in `compose.yaml`.
