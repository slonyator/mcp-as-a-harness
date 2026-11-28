---
name: spec-interview
description: "Resolve material requirements gaps with the user and write or revise a feature specification. Use for a requested requirements interview or an underspecified feature that needs a spec."
---

# Spec interview

Read the feature brief, any existing spec, and the relevant interfaces and tests. For each unanswered question, distinguish what the repository establishes from what requires a product decision.

Ask one decision at a time when the answer changes the next question. Group independent decisions when that saves a round. Give concrete options and a recommendation when the tradeoff is real. Keep routine, reversible choices moving and record any assumption that affects the outcome. Stop when the required behavior can be verified.

Use the requested spec location or update the existing spec in place. For a new local spec without a destination, use `.workspace/tasks/<feature>/spec.md`. Capture the goal, observable behavior, failure cases, compatibility constraints, and acceptance criteria. Separate open decisions from agreed requirements. Keep decision rationale in a separate log only when requested or when maintaining an existing log.

When assigned by orchestrator, report the spec path, decisions and assumptions, and unresolved product questions to the orchestrator. Ask the orchestrator to route any user decisions.
