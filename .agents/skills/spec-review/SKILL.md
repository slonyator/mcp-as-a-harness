---
name: spec-review
description: "Review a feature specification or technical design for correctness, testability, compatibility, and unnecessary complexity before implementation."
---

# Spec review

Read the full proposal and inspect the relevant callers, tests, and constraints. Identify requirements with multiple plausible interpretations or no observable acceptance condition. Verify claims about existing behavior against the repository.

For consequential design choices, compare viable shapes using ownership of state, public API size, failure recovery, and migration cost. For a removal or migration, trace readers, writers, configuration, and existing data through the transition. Flag abstraction or infrastructure only when you can show its cost or the concrete need it addresses.

Return findings in severity order with a spec location, evidence, consequence, and suggested correction or decision. Distinguish a blocker from a follow-up and state whether the spec is ready. Edit the spec or save a separate report when the user asks for it.

When assigned by orchestrator, own corrections within the agreed requirements, recheck the revised spec, and report readiness, edits and evidence to the orchestrator. Escalate decisions that change requirements.
