---
name: code-review
description: "Review a diff, branch, or patch for concrete behavioral defects and regressions, including missing verification that could hide a defect."
---

# Code review

Confirm the review range and inspect the diff in context. Trace affected callers and follow changed values through the normal entry point. Where relevant, check old data, failure paths, and concurrent or retried operations. Use existing tests or narrowly scoped checks to resolve uncertainty about reachable behavior.

Lead with actionable findings in severity order. For each finding, give the changed file and line, a concrete triggering condition, and the consequence. Report missing verification when it leaves a specific material risk unresolved. If there are no findings, state that and describe any meaningful limits on the review. Apply fixes when the user requests them.
