---
name: tdd
description: "Implement a behavior change or regression using incremental pytest tests through the public interface. Use when the user asks for TDD or a task explicitly calls for test-first work."
---

# TDD

Start from the requested behavior or task acceptance criteria. Find the smallest public entry point that can demonstrate it. For a regression, use the smallest input or state that reproduces the issue.

Run one focused test and confirm it fails for the intended reason. Implement the smallest correct change and rerun it. Repeat for materially distinct behavior, then refactor with passing tests. Assert observable results and state transitions. Use real in-process collaborators when practical and replace I/O, time, or remote services at stable boundaries when needed.

After the focused red–green cycle, use local Sem with cloud sharing off to identify related regression tests, for example `sem impact --diff HEAD --tests` for uncommitted changes. Check that suggested tests cover the affected callers and include relevant new files and tests directly. Use source and existing tests if Sem is unavailable or local-only operation cannot be established.

After green, verify in Logfire, not only by the assertions. A behavior change that crosses a package or service boundary gets, or extends, an integration test in `tests/integration/`; run it with `make test-telemetry TELEMETRY_TESTS=<test-path>` and query its trace as `.agents/skills/telemetry-verification/SKILL.md` says. Check the change's spans, logs, levels, attributes, parentage and timing, and that nothing unexpected appears: errors, warnings, retries or duplicate spans. Then read the trace for simplification: redundant spans, noisy or duplicate logs, needless awaits, retries or round trips, slow steps. Refactor, rerun the test and `make check`, and query again. A unit test proves one interface; the integration trace proves the system did the right thing. A finished task reports its queries and their results as evidence.

Run focused tests with `uv run --locked pytest <test-path>` and run the applicable repository checks before reporting completion. If `make check` skips a target, report the skip separately from checks that passed. Update a task checklist only when the work uses one and the criterion has evidence.

For a designed task, use its reviewed Verification section as the implementation target. Map each criterion to the test or other evidence that proves it. If a material criterion is ambiguous or untestable, refine it through task-design and task-review before implementing that behavior. Direct TDD requests can establish the same contract inline.

When telemetry is a criterion, use Logfire's `logfire.testing` pytest plugin and `capfire` fixture to capture expected signals in process. Use hosted Logfire for delivery checks and for the verification above, following AGENTS.md for the EU `slonyator/mcp-harness` project. Filter hosted evidence by the specific service, operation, trace or run ID, and time window. A smoke trace establishes delivery only. Report each criterion's evidence and any check that could not run.

When assigned by orchestrator, report invalid verification targets or prerequisite changes as soon as they surface. The orchestrator coordinates any contract correction with the task reviewer. Return changed files and criterion-level evidence, including any skipped checks and unresolved blockers.
