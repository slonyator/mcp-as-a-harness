---
name: gitnexus
description: "Trace indexed code relationships, execution flows, and change impact using GitNexus. Use when mapping an existing codebase or grounding a task in its callers and dependencies."
---

# GitNexus

Check `gitnexus status` for the intended checkout before using graph results. If the index is missing or stale, refresh it with `gitnexus analyze --index-only` so analysis leaves repository instructions and skills alone. Coordinate refreshes with the orchestrator when agents share a checkout.

Prefer the GitNexus MCP tools when exposed. Use `gitnexus query <concept>` to find execution flows, `gitnexus context <symbol>` to inspect callers and callees, and `gitnexus impact <symbol>` to trace affected code. Use `gitnexus trace <from> <to>` when investigating a specific path.

Confirm material findings against the current source and tests. An index can miss unindexed changes, dynamic dispatch, and runtime state. If GitNexus is unavailable or cannot answer the question, trace the relevant code with `rg` and direct reads and report any remaining uncertainty.
