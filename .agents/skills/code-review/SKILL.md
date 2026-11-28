---
name: code-review
description: "Review a diff, branch, or patch for concrete behavioral defects and regressions, including missing verification that could hide a defect."
---

# Code review

Confirm the review range and inspect the diff in context. Trace affected callers and follow changed values through the normal entry point. Where relevant, check old data, failure paths, and concurrent or retried operations. Use existing tests or narrowly scoped checks to resolve uncertainty about reachable behavior.

For code changes, use Sem locally with cloud sharing off. Run `sem diff <review-range>` and `sem impact --diff <review-range> --tests` to identify changed entities, affected callers, and candidate tests. Use the range that matches the review, such as `HEAD` for local changes. Read the raw diff and relevant untracked files as well, since semantic analysis can omit new files and non-code changes. If Sem is unavailable or local-only operation cannot be established, trace impact from Git and source.

Lead with actionable findings in severity order. For each finding, give the changed file and line, a concrete triggering condition, and the consequence. Report missing verification when it leaves a specific material risk unresolved. If there are no findings, state that and describe any meaningful limits on the review. Apply fixes when the user requests them.
