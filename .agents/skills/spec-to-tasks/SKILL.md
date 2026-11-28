---
name: spec-to-tasks
description: "Turn an agreed specification into ordered, independently verifiable implementation tasks that deliver observable behavior."
---

# Spec to tasks

Read the spec and trace relevant entry points, dependencies, and test seams. Make each slice expose a usable behavior or a verifiable migration outcome. Include only the layers that slice needs and name genuine prerequisites explicitly. Use the first slice to prove a representative path when an integration is still uncertain.

For each task, give the outcome, concrete acceptance criteria, dependencies, and a verification route. Use the spec's terms. Check that every agreed requirement maps to a task and that tasks can leave the repository in a usable state. Flag unresolved decisions on the affected tasks and continue slicing the settled work.

Use the requested output format. When writing files alongside a local spec, put them in its `tasks/` directory as `01-<slug>.md`, `02-<slug>.md`, and so on.

When assigned by orchestrator, return the task paths, dependency order, requirement coverage, and blockers to the orchestrator.
