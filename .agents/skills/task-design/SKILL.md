---
name: task-design
description: "Turn a sliced implementation task into a concrete design and verification contract before coding. Use after spec-to-tasks or when a task needs a testable implementation target."
---

# Task design

Read the task and its source spec. Trace the public entry point and the existing behavior and tests it touches. Record the smallest design that satisfies the task, including any meaningful interface, state owner, dependency, or compatibility constraint. Ask about unresolved choices only when they change the behavior or verification contract.

Use the sibling GitNexus skill when the task touches existing code. Trace the entry point and its callers to identify the verification seam and any compatibility cases the task must cover.

Update the task in place with a **Verification** section. For each acceptance criterion, record:

- **Setup and stimulus** — initial state or fixture, concrete input, and the public operation to exercise.
- **Expected observation** — exact result, state transition, or failure to assert. Name any invariant that must still hold afterward.
- **Evidence** — test selector, command, or reproducible procedure and its pass condition. Label a planned test as planned. For an existing regression, record the baseline failure when it can be reproduced.

Choose a deterministic pytest check for behavior that can be exercised locally. When telemetry is part of the contract, specify the expected span, log, or metric and the relevant attributes or relationships. Name whether evidence comes from in-process capture or a hosted query. A hosted check needs the exact project, operation, run correlation, and bounded time window.

When assigned by orchestrator, return the task path, verification targets, assumptions, and blockers to the orchestrator. Provide design context to the reviewer when asked.
