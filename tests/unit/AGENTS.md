# Unit test standards

Unit tests prove the behavior of one `src/mcp_harness` interface in
process: no external network, no secrets, no subprocesses, no containers.
A loopback socket served by the test's own process is fine when the
interface under test is the server or the client of that socket. Tests
that span several packages, restart a real server under a running app or
run an entry point belong in `tests/integration/`; those that need the
Docker stack belong in `tests/e2e/`.

## File layout mirrors `src/mcp_harness/`

One test file per source module, name matched exactly
(`src/mcp_harness/client_agent/routes.py` →
`tests/unit/client_agent/test_routes.py`,
`src/mcp_harness/contract.py` → `tests/unit/test_contract.py`); the test
lives where the tested code lives, never in a file named after a feature,
a test kind or an event. Beside the mirror tree sit only `conftest.py`
files, `__init__.py` files and plain helper modules that tests import
(`tests/unit/client_agent/support.py`, `tests/unit/server_agent/helpers.py`).
A large test module may split into a same-named package of themed
modules (`tests/unit/client_agent/test_routes/`), whose classes count
together. A source module whose name starts with an underscore
(`__init__.py`, `__main__.py`) has no mirror test module; entry points
are proven in `tests/integration/`.

## One class per interface name

Each interface name gets one `Test<Name>` class, PascalCase of its last
segment. The interface names are the exported functions of a package
with `__all__` and the public methods of its exported classes; for a
top-level module or an `__all__`-less package, its public functions and
the public methods of its public classes. `Protocol` classes contribute
nothing, and neither do pydantic models, dataclasses, `TypedDict`s and
enums that only declare fields or members: they are proven through the
functions that build and read them. Internals are tested through those
classes; an edge case the interface cannot reach is a test named for the
case inside the interface's test module, never a class of its own. No
test function lives at module level, and no test module mirrors a source
module that does not exist.

Test methods are `test_<what it asserts>`: observable behavior, not
implementation.

## No tests of private names

No test imports a name that starts with an underscore from `mcp_harness`,
calls or reads a private attribute of an object that is not the test's
own `self` or `cls`, or hands a private name to `getattr`, `setattr`,
`delattr`, `hasattr` or to a dotted `mcp_harness` target of
`monkeypatch` or `mocker`. A branch that no public interface reaches is
dead code or a test-only seam: remove it from `src/` instead of
testing it.

## Gates

- `tests/lint/test_interface_scan.py` (scanner in
  `tests/lint/interface_scan.py`) enforces the layout and the class per
  interface name: gaps, strays, orphan test modules and loose test
  functions.
- `tests/lint/test_private_names.py` (scanner in
  `tests/lint/private_names.py`) enforces the rule above. The scan is
  syntactic: it flags a private attribute by its name, and does not see a
  private name reached through an alias or a name built at run time.

Both run with the rest of the suite under `make check`.

## Async and mocking

- `@pytest.mark.asyncio` on every async test (pytest-asyncio runs in
  strict mode); a test never calls `asyncio.run()`.
- `monkeypatch` and `mocker` patch the name where it is used; patch a
  third-party boundary, never the code under test.
- A test waits on events, never on the clock; where a real delay is the
  behavior, it is short and its margin is large.

## Fixtures, fakes and helpers

A fixture exists only when two or more tests share identical setup;
otherwise the setup is inline. Helpers carry plain names (no leading
underscore) and contain no comments; a rationale goes into the docstring
of the helper or test it explains. A fixture or helper lives with the
suite that owns it, and another tier imports it from there:

- `tests/conftest.py` holds the in-memory MCP client helpers and the
  autouse isolation of model requests and Logfire.
- `tests/spans.py` holds the readers of captured spans and logs.
- `tests/unit/client_agent/` holds the in-process ASGI access to the
  client app, the restartable MCP server and the scripted model.
- `tests/unit/server_agent/helpers.py` holds the recording model and the
  fake event streams of the event agent.

## Telemetry

A test of a behavior that emits telemetry asserts its exact span or log
names, levels and attributes through the readers in `tests/spans.py`;
the spans and logs `src/` emits are contract.
