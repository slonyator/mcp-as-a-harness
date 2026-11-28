---
name: diagnose-bug
description: "Investigate a failing test, regression, or unexpected runtime behavior using a reproducible check and evidence that distinguishes possible causes."
---

# Diagnose bug

Capture the expected and observed behavior and build the smallest repeatable check at the affected boundary. For intermittent failures, record the seed, timing, environment, or input that changes the result. Keep production inputs and credentials out of scratch artifacts.

Trace the failing value or state to the earliest point where it differs from the expected path. Choose a check that can falsify the leading explanation. Use temporary tests or instrumentation narrowly and remove temporary artifacts before finishing.

When a fix is in scope, verify that the same check fails on the old behavior and passes with the fix, then run relevant checks for neighboring behavior. If reproduction is blocked, report the strongest evidence, the missing input, and the remaining uncertainty.

Use the sibling GitNexus skill to trace plausible execution paths when the fault crosses symbols or modules. Compare the indexed path with the actual run and confirm important edges in source.

When Logfire is relevant, use the EU `slonyator/mcp-harness` project named in AGENTS.md. Correlate by trace or run ID, service, and time window. Follow the span hierarchy and failure attributes to narrow the cause, then reproduce the behavior locally when practical.
