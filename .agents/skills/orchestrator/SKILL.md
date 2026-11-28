---
name: orchestrator
description: "Coordinate agents through the full spec-driven feature workflow, from specification review and task slicing through reviewed designs, TDD, and integrated verification."
---

# Orchestrator

Own the feature outcome, decisions, stage order, and integrated verification. Start from the artifacts the user already has and confirm which stages they satisfy. Follow this sequence for the requested scope:

1. Spawn a `spec-interview` agent when requirements need a spec or user decisions.
2. Spawn a separate `spec-review` agent. Advance when the reviewed spec is ready.
3. Spawn a `spec-to-tasks` agent against the reviewed spec. Check requirement coverage and task dependencies.
4. For each slice, spawn a `task-design` agent. When its design is ready, spawn a separate `task-review` agent. The reviewer edits the design directly to resolve findings within scope, rechecks the verification contract, and hands back the corrected artifact.
5. For each dependency-ready, reviewed task, spawn a `tdd` agent. The orchestrator verifies the integrated result against the spec and runs applicable repo checks. Report criterion-level evidence, skipped checks, and remaining blockers.

## Agent coordination

Start a fresh agent for every stage invocation, including each task's design, review, and TDD. Have each agent load its corresponding sibling skill. Keep the orchestrator responsible for scheduling, handoffs, and user decisions. Continue follow-ups with the assigned agent so it retains context and ownership. If delegation is unavailable or disallowed, tell the user and use the same stage boundaries and handoffs in sequence.

Give each agent the exact input artifacts and revisions, expected output, writable scope, verification target, and relevant decisions. Tell it to report to the orchestrator when it finds a blocker, proposes a contract change, or finishes.

## Parallel scheduling

Keep a queue of ready stage invocations and start as many as available agent slots and safe write scopes allow. Different tasks can be in design, review, or TDD at the same time. Schedule each task's review once its design is ready, and its TDD once review is ready and implementation prerequisites are integrated. Design and review can proceed before a prerequisite lands when its contract is settled and sufficient for the stage.

Keep one writer per artifact in a shared checkout. Give implementations that may touch the same files separate worktrees or serialize those edits if isolation is unavailable. When an agent reports a handoff or blocker, reassess which tasks can proceed and fill free slots with ready work.

For graph-based assignments, check GitNexus index freshness in the target checkout using the sibling GitNexus skill. Coordinate refreshes and pass the relevant source revision to agents.

When integrating agent branches, assign one integration owner. From the intended target branch, use `weave preview <branch>` to inspect each proposed merge. After resolving a conflict, run `weave check` while merge context is available and before completing the merge. Address findings, then run affected tests and required repo checks. If Weave cannot verify, inspect the Git merge stages and run the relevant checks. Keep merge-driver setup and publishing outside this workflow unless requested.

Require each handoff to name the stage and task, status, artifact paths or changed files, decisions and fixes, evidence, and any remaining blocker. Record consequential decisions in the spec or task they govern. Relay upstream changes to affected agents and recheck downstream artifacts when their inputs become stale. Agents may ask each other for factual context, with any consequential decision or blocker reported to you. Route unresolved product decisions to the user and keep unaffected work moving.

Keep the assigned reviewer responsible for in-scope fixes. A reviewer who finds a spec conflict, unresolved product choice, or change affecting other tasks should tell you exactly what is at stake. Resolve it with the relevant agents or the user, then return the same review to that reviewer to apply or verify the correction. If implementation exposes a flawed verification target, send the evidence to the task reviewer and resume TDD against the corrected, reviewed target.
