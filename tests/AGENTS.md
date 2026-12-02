# Test standards common to every tier

This file is the index for `tests/`: the table says which tier answers which
question, each tier's `AGENTS.md` holds its own rules, and the sections below
hold the rules every tier shares. Read the tier's file before touching its
directory.

| Tier | Make target | What it proves | Rules |
|---|---|---|---|
| `unit/` | `make check` | Behavior of one `src/mcp_harness/` interface in process, no network, at full branch coverage | `tests/unit/AGENTS.md` |
| `lint/` | `make check` | Repo-wide structural gates over the source tree and the guides | `tests/lint/AGENTS.md` |
| `integration/` | `make check` | The client app, the MCP server and the event agent together in one process, with a fake model, plus each service's entry point and the restart of a running server | `tests/integration/AGENTS.md` |
| `e2e/` | `make e2e` | The real Compose stack with a real model | `tests/e2e/AGENTS.md` |

A new tier directory gets its own `AGENTS.md` and a row here.

## Shared files

- `tests/conftest.py` holds the fixtures and in-memory MCP helpers every tier
  may use. Its autouse fixture blocks real model requests and captures Logfire
  in memory, so no test calls a model or sends telemetry unless it is `e2e/`.
- `tests/spans.py` holds the readers for captured spans and logs. Tests assert
  on telemetry through it.
- `tests/support/` holds the helper modules and fakes that tests import. It is
  not a tier and holds no tests; no tier imports a helper from another tier.

## Telemetry

- **Each test's telemetry can go to Logfire as well as in memory.**
  `make test-telemetry` sends the integration tier, one trace per test, tagged
  with a run id, the commit and the branch; it never runs in `make check`.
- **A green run is verified in its trace.** Query it as
  `.agents/skills/telemetry-verification/SKILL.md` says.

## Tooling

- **pytest only.** `unittest` is banned; use `pytest-mock`'s `mocker` and
  pytest's `monkeypatch`.
- **Asyncio runs in strict mode**, so an async test is marked explicitly.
- **Warnings are errors.** A test that provokes a warning on purpose scopes the
  filter to itself.
- **Coverage is 100% of branches in `src/`**, enforced by `make check`.

## Arrange, Act, Assert in order

Every test runs three phases in order: set up state, exercise the code under
test, then check outcomes. Checks wait until setup is done, and once they start
no more production code runs; a late call moves up into the act phase.

A value that must be narrowed or awaited to proceed is setup, not an outcome
check. It sits next to the call it narrows; the real outcome checks stay grouped
at the bottom.

## Test helpers carry plain names

A helper a test uses, whether it only asserts or also drives calls the
assertions depend on, has a public name, even inside a test class. It is the
test's own logic and the part a review scrutinizes, so it is named for what it
checks or does, never with a leading underscore. A module-level constant local
to one test file keeps its underscore.

## No comments

Tests carry no comments. Names and small helpers carry the meaning; a "why"
goes in a docstring or the commit message.

## Prove behavior, not structure

- **A test goes through the public interface** and fails when the behavior
  breaks, not when the code is reorganized.
- **No duplicate proof.** One behavior is proven in one place; a test that
  another test already covers is deleted.
- **No test-only seam in production code.** Tests build their inputs from the
  public interface and the fakes in the test tree.
