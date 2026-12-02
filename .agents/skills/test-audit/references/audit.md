# Audit workflow

- Use after [authoring gate](../SKILL.md#authoring-gate).
- Whole-subsystem campaigns: also require [CAMPAIGN.md](../CAMPAIGN.md).

## Boundaries and cost

Prefer the strongest boundary that is still cheap. In this repository, from
strongest to weakest:

- **Docker e2e** (`tests/e2e`, `make e2e`, opt-in via `MCP_HARNESS_E2E=1`):
  whole stack and real model; skipped by `make check`. Never the only owner of
  a contract that `make check` must guard.
- **Real HTTP** (`tests/client_agent/http_server.py` `RestartableMcpServer`,
  `test_serving.py`): loopback Streamable HTTP or uvicorn. Owns restart,
  outage, reconnect, signal and shutdown contracts. About 1–2.5 s per test.
- **In-process app** (`tests/client_agent/asgi.py` `serving`): FastAPI app with
  its lifespan, HTTP routes and SSE streams. Owns client-agent API contracts.
- **In-memory MCP** (`tests/conftest.py` `connect`, `listen`): real FastMCP
  server and client without sockets. Owns tool, event and skill contracts.
- **Unit**: pure functions and parsers (settings, delay parsing, models).
  Owns input tables; entry points need one accepted and one rejected case.

Telemetry: assert through the `capfire` fixture (`logfire.testing`), by span or
log name/template, level and attributes. Models: `FunctionModel` scripts;
`ALLOW_MODEL_REQUESTS` is off for every test.

## Junk patterns

Reject new matches unless [retention bar](#retention-bar) identifies independent
contract. Audit existing matches:

- Assertion-free probes, self-comparisons, identity copiers, subject-generated
  expected values (e.g. comparing to a value production copies).
- Assertions on a value the test computed itself.
- Copied inventories/manifests/export lists; exact source/import/string greps.
- Private helper/call-shape tests duplicating boundary proof; replays of the
  same flow at a lower layer (e.g. agent function and HTTP route).
- Test-only constants/exports/parameters/defaults; production paths called only
  by tests.
- `monkeypatch` replacements that implement the asserted behavior.
- Fixtures supplying results or ordering the owner should produce.
- Negative controls passing on unrelated guard or unreachable rejection.
- Parametrize rows that repeat another suite's table at a weaker layer.
- Names promising behavior inputs/assertions never exercise; assertions the
  name does not promise.

## Retention bar

- Keep independent HTTP/OpenAPI, MCP tool schema, event, skill, protocol,
  config/env default, telemetry, entry-point, architecture and security
  contracts. Keep observable ordering + credible regressions.
- Source inspection valid when cheapest independent guard of a user-facing
  boundary (e.g. `tests/server_agent/test_boundaries.py`) and survives
  identifier-only refactoring.
- Static/slow ≠ deletion reason. Baseline failure may be product bug:
  reproduce + repair owner; never delete test for it.

## Candidate evidence

- Before editing: read full test, production owner, entry point, callers,
  callees, siblings, overlapping proof, history (`git log -p`, `sem` when
  available). Dependency-backed claims: inspect dependency source/types under
  `.venv`. Read AGENTS.md.
- Record each candidate's:
  - Exact name/location + detectable failure.
  - Non-test callers of covered production/support seam (grep `src/` and all
    of `tests/`, including `e2e` and `integration`).
  - Stronger remaining owner proof, or why none needed.
  - History/reason it exists + deletion it unlocks.
  - Risk + focused validation command.
- Missing evidence: no deletion. Discovery read-only; report before edits.
  Prefer few high-confidence candidates. Parallel work may split independent
  owners into separate worktrees, one file set per worker.
- Delete obsolete seams/dead paths; move retained regressions to owner;
  consolidate repeated tables into their owner suite.
- Prefer net-negative production LOC. Never add replacement implementation tests
  or turn uncertainty into cleanup.

## Validation and handoff

- Focused: `uv run --locked pytest <changed and owner test paths>`.
- Full: `make check` (ruff, bandit, pylint, tach, deptry, mypy, basedpyright,
  pyrefly, ty, pytest with 100% branch coverage). Report skipped targets and
  skipped e2e tests separately from passes.
- Coverage drop after a deletion means the test was the only proof: keep it,
  or delete the production path if it is dead. Never add a test just to restore
  coverage.
- Rewritten or merged keeper: make one deliberate mutation of the production
  owner, confirm the keeper goes red, restore with `git checkout -- src/`.
- Removed tests orphan helpers, fixtures and imports: ruff and pylint flag
  unused imports; grep `tests/` support modules (`conftest.py`, `support.py`,
  `helpers.py`, `spans.py`) for helpers left without callers.
- Inspect `git diff --numstat`; review with the `code-review` skill.
- Report causes, removed categories/seams, retained false positives, proof/cost,
  production versus test/support LOC, PR state, follow-ups.
- Commit per change; commit/push/merge only when authorized. Refresh from
  `master` + rediscover before another audit batch.
