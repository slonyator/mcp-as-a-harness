# Unit test standards

Unit tests prove the behavior of one `src/mcp_harness` interface in
process: no external network, no secrets, no subprocesses, no containers.
A loopback socket served by the test's own process is fine when the
interface under test is the server or the client of that socket. Tests
that span several packages, restart a real server under a running app or
run an entry point belong in `tests/integration/`; those that need the
Docker stack belong in `tests/e2e/`.

## File layout is an exact mirror of `src/mcp_harness/`

Every source module has exactly one mirror: a test file, name matched
exactly (`src/mcp_harness/client/routes.py` →
`tests/unit/client/test_routes.py`, `src/mcp_harness/contract.py` →
`tests/unit/test_contract.py`), or the test package that replaces it
(below). The test lives where the tested code lives, never in a file or
package named after a feature, a test kind or an event. The only other
Python files in the tree are a `conftest.py` and an `__init__.py` in a
directory that mirrors a source package or at the top of a mirror test
package. A helper module that tests import lives in `tests/support/`,
never here, and never as a `test_*.py` module of a mirror test package. A
source module whose name starts with an underscore (`__init__.py`,
`__main__.py`) has no mirror test module; entry points are proven in
`tests/integration/`.

- **One source module may be mirrored by a test package instead of one file.** `tests/unit/<pkg>/test_<mod>/` holds the `Test<Name>` classes of `<pkg>/<mod>.py` across its top-level `test_*.py` modules, each named after an interface name it tests, and replaces `test_<mod>.py`, never sits beside it.

## One class per interface name

Each interface name gets one `Test<Name>` class, PascalCase of its last
segment. The interface names are the exported functions of a package
with `__all__` and the public methods of its exported classes; for a
module of that package that `__all__` exports nothing from, a top-level
module or an `__all__`-less package, its public functions and the public
methods of its public classes. `Protocol` classes contribute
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
  interface name: gaps, strays, source modules without a test module,
  orphan files and loose test functions.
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
of the helper or test it explains. A fixture used by one package of the
unit tree lives in that package's `conftest.py`; a helper module that
tests import lives outside the tier:

- `tests/conftest.py` holds the in-memory MCP client helpers and the
  autouse isolation of model requests and Logfire.
- `tests/spans.py` holds the readers of captured spans and logs.
- `tests/support/` holds the in-process ASGI access to the client app,
  the restartable MCP server, the scripted model, and the recording
  model and fake event streams of the event agent.

## Telemetry

A test of a behavior that emits telemetry asserts its exact span or log
names, levels and attributes through the readers in `tests/spans.py`;
the spans and logs `src/` emits are contract.
