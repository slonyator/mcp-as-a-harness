# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and a skill, and two agents use it as MCP clients only. `README.md`
describes the architecture, the contract and how to run the stack.

This file is the index. The table says where to look, and the sections below
hold the rules that apply everywhere. Read the guide of the directory you are
about to edit.

| Area | What it covers | Guide |
|---|---|---|
| `src/mcp_harness/` | The package map, the shared modules and the dependency rule | `src/mcp_harness/AGENTS.md` |
| `src/mcp_harness/contract/` | The shared MCP contract: schemas, names and the helpers both sides use | `src/mcp_harness/contract/AGENTS.md` |
| `src/mcp_harness/client/` | The HTTP service that turns user text into tasks and streams results | `src/mcp_harness/client/AGENTS.md` |
| `src/mcp_harness/mcp_server/` | MCP server task tools, the created event and the skill | `src/mcp_harness/mcp_server/AGENTS.md` |
| `src/mcp_harness/server_agent/` | The event agent that processes created tasks | `src/mcp_harness/server_agent/AGENTS.md` |
| `tests/` | Rules shared by every test tier, and the tier index (unit, repo-wide lint gates in `tests/lint/`, integration, e2e) | `tests/AGENTS.md` |
| `docs/logfire.md` | Logfire smoke test and delivery check | `docs/logfire.md` |
| `.agents/skills/` | Agent skills: specs, tasks, review, TDD, test audits | the skill itself |

## Commands

`make` is the interface; the `Makefile` lists the targets and `tests/AGENTS.md`
the one per test tier. Python 3.14 and uv only.

```sh
uv sync --locked --all-extras
make check
```

`make check` runs ruff, bandit, pylint, tach, deptry, mypy, basedpyright,
pyrefly, ty and pytest with 100% branch coverage. It makes no network or
paid-model calls. `make e2e` is opt-in and paid (`tests/e2e/AGENTS.md`);
`make check` never runs it. While you iterate, run only what the change
touches, for example `uv run --locked pytest path/to/test_file.py::test_name`;
run `make check` before you push.

## Rules that apply everywhere

- **Agents talk to the server over MCP only.** There are no direct
  agent-to-agent calls and no tool that invokes an agent.
- **Services share only `contract` and `telemetry`.** The `[tool.tach]`
  section of `pyproject.toml` enforces it (`src/mcp_harness/AGENTS.md`).
- **Every service entry point configures Logfire before it adds framework
  instrumentation.** A deployment supplies the write token through its secret
  store, never a tracked file (`docs/logfire.md`).
- **Keys and credentials stay out of git.** `.env` and `.logfire/` are ignored;
  `.env.example` lists the variables.
- **State lives in memory.** Nothing is persisted.
- **Tests come first.** A behavior change or fix starts with a failing test
  (`tests/AGENTS.md`).
- **A change is verified in Logfire, not only by green tests.** Run the
  affected integration test with `make test-telemetry` and query its trace
  (`.agents/skills/telemetry-verification/SKILL.md`).
- **No comments in `src/` or `tests/`**, suppression comments included. A "why"
  goes in a docstring (`tests/lint/test_no_comments.py`).
- **`object` is banned in annotations and `cast()` targets.** An exception sits
  in the gate's allowlist with a reason
  (`tests/lint/test_object_annotation_gate.py`).
- **Every span or log name `src/` opens is a string literal and is asserted in
  `tests/`** (`tests/lint/test_span_names.py`,
  `tests/lint/test_logfire_literal_names.py`).
- **Unit tests mirror `src/mcp_harness/`, one class per public interface
  name** (`tests/lint/interface_scan.py`).
- **No test touches a private name of `mcp_harness`**
  (`tests/lint/private_names.py`).
- **Entry points and multi-package wiring are tested in `tests/integration/`**,
  never in `tests/unit/`.

## Working agreements

- Never use `--no-verify`. Hooks always run; fix the issue, never bypass them.
- Preserve every strict checker setting when adding code. Solve findings
  structurally: no suppression comments, no `assert` in `src/`, imports at the
  top.
- basedpyright allows unknown types only in `src/mcp_harness/contract/upstream/`,
  as that directory's `AGENTS.md` says.
- A guide holds rules that outlive a feature. Each rule is one headline that
  says what must stay true, never how the code achieves it. A guide names only
  directories and file paths: no class, function, field, flag or setting, and
  never a line number (`tests/lint/test_no_line_references.py`). A rule changes
  only when it is added, dropped or reversed; rewording or restyling a rule is
  forbidden. A guide's intro and the index rows describe what exists, so they
  stay true and are corrected whenever what they describe changes.
- Every directory with rules has an `AGENTS.md` and a `CLAUDE.md` containing only
  `@AGENTS.md`. A new source package or test tier gets both, and a row in the
  index above or in `tests/AGENTS.md`. `tests/lint/test_guides.py` enforces it.
- Guides, docstrings and PR text state what is true now. Never narrate what
  changed or earlier versions; that belongs in the commit message.
- Before adding anything: existing helper, then stdlib, then an installed
  dependency, then new code. Pin new dependencies exactly in `pyproject.toml`.
- Stay inside the task. Report anything else as a follow-up.
- Call something blocked only after trying it, and quote the error.

## Reviewing

Check the change against every `AGENTS.md` on its path and against the code it
describes. Order findings by severity, cite file and line, and mark each as
blocking or not. Flag only what the change introduces or rewrites. A guide edit
is blocking unless it adds, drops or reverses a rule, or corrects an intro or
index row that was false against the code.
