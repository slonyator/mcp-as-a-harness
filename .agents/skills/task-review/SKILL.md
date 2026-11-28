---
name: task-review
description: "Review a designed implementation task for spec alignment and whether its verification contract can distinguish pass from fail before TDD."
---

# Task review

Read the task, source spec, and affected entry point or planned public seam. Check that the slice fits its dependencies and that its design accounts for any relevant existing callers or persisted data.

Use the sibling GitNexus skill to check the proposed boundary against affected callers and flows when existing code is involved. Use those findings to look for missing cases.

Walk each verification case as a future implementer would. Check that the setup is obtainable, the action is clear, and the result can distinguish correct behavior from a plausible wrong implementation. Check planned selectors and commands against repo conventions. For a hosted check, confirm that fresh evidence can be correlated to the specific run and that the expected signal can answer the criterion.

During an orchestrated review, edit the task directly to resolve findings within the agreed requirements and your assigned write scope. Consult the designer when context is missing. Escalate scope changes, spec conflicts, and cross-task effects to the orchestrator. Recheck the revised task and report the artifact path, fixes, evidence, and remaining blockers to the orchestrator.

Report **Ready** when every material criterion has actionable evidence and prerequisites are clear. Otherwise report **Needs changes** with the affected criterion, why it cannot be verified, and the smallest correction. Mark any criterion that requires a decision from the user. Keep the review focused on the task's readiness.
