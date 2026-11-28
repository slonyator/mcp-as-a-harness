---
name: orchestrator
description: "Coordinate agents through the full spec-driven feature workflow, from specification review and task slicing through reviewed designs, TDD, and integrated verification."
---

# Orchestrator

Own the feature outcome, decisions, stage order, and integrated verification. Start from the artifacts the user already has and confirm which stages they satisfy. Follow this sequence for the requested scope:

1. Establish the spec with `spec-interview` when requirements need a spec or user decisions.
2. Run `spec-review`. Advance when the reviewed spec is ready.
3. Run `spec-to-tasks` against that spec. Check requirement coverage and task dependencies.
4. For each slice, run `task-design`, then assign `task-review` to a different agent when available. The reviewer edits the design directly to resolve findings within the agreed scope, rechecks the revised verification contract, and hands back the corrected artifact.
5. Send dependency-ready, reviewed tasks to `tdd`. Verify the integrated result against the spec and run applicable repo checks. Report criterion-level evidence, skipped checks, and remaining blockers.

## Agent coordination

When delegation is available and authorized, assign each stage to an agent with the corresponding sibling skill. Give it the exact input artifacts and revisions, expected output, writable scope, verification target, and relevant decisions. Tell it to report to you when it finds a blocker, proposes a contract change, or finishes. Keep one writer per artifact at a time. Run independent work concurrently when write scopes are disjoint or isolated. Run reviews after their inputs are ready and implementations after their prerequisites have landed. If running solo, apply the same handoffs and checks in sequence.

For graph-based assignments, check GitNexus index freshness in the target checkout using the sibling GitNexus skill. Coordinate refreshes and pass the relevant source revision to agents.

When integrating agent branches, assign one integration owner. From the intended target branch, use `weave preview <branch>` to inspect each proposed merge. After resolving a conflict, run `weave check` while merge context is available and before completing the merge. Address findings, then run affected tests and required repo checks. If Weave cannot verify, inspect the Git merge stages and run the relevant checks. Keep merge-driver setup and publishing outside this workflow unless requested.

Require each handoff to name the stage and task, status, artifact paths or changed files, decisions and fixes, evidence, and any remaining blocker. Record consequential decisions in the spec or task they govern. Relay upstream changes to affected agents and recheck downstream artifacts when their inputs become stale. Agents may ask each other for factual context, with any consequential decision or blocker reported to you. Route unresolved product decisions to the user and keep unaffected work moving.

Keep the assigned reviewer responsible for in-scope fixes. A reviewer who finds a spec conflict, unresolved product choice, or change affecting other tasks should tell you exactly what is at stake. Resolve it with the relevant agents or the user, then return the same review to that reviewer to apply or verify the correction. If implementation exposes a flawed verification target, send the evidence to the task reviewer and resume TDD against the corrected, reviewed target.
