---
name: spec-interview
description: "Resolve material requirements gaps with the user and write or revise a feature specification. Use for a requested requirements interview or an underspecified feature that needs a spec."
---

# Spec interview

Read the feature brief, any existing spec, and the relevant interfaces and tests. For each unanswered question, distinguish what the repository establishes from what requires a product decision.

In a standard interview, ask about decisions that change observable behavior, compatibility, failure semantics, or acceptance criteria. For every material decision you raise, give a concrete recommendation and explain the tradeoff. Ask dependent questions only after their prerequisites are settled. Group independent decisions when that saves a round. Make routine, reversible implementation choices and record assumptions that affect the outcome. Stop when the required behavior can be verified.

Use a deeper interview when the user asks to pressure-test the design or when a decision is expensive to reverse. Examine the viable alternatives, their downstream consequences, and what happens when their assumptions fail. Bring the consequential choices and your recommendations to the user. Confirm agreement on those choices before handing off for implementation.

Use the requested spec location or update the existing spec in place. For a new local spec without a destination, use `.workspace/tasks/<feature>/spec.md`. Capture the goal, observable behavior, failure cases, compatibility constraints, and acceptance criteria. Separate open decisions from agreed requirements. Keep decision rationale in a separate log only when requested or when maintaining an existing log.

When assigned by orchestrator, report the spec path, decisions and assumptions, and unresolved product questions to the orchestrator. Ask the orchestrator to route any user decisions.
