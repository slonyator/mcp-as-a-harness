---
name: improve-codebase-architecture
description: "Scan the codebase for deepening opportunities backed by history, the call graph and Logfire traces, present them as a visual HTML report, then interview the user through the one they pick."
disable-model-invocation: true
---

# Improve codebase architecture

Surface architectural friction and propose **deepening opportunities**: refactors that turn shallow modules into deep ones. The aim is testability and navigability for agents.

## Vocabulary

Use these terms exactly in every suggestion. Don't drift into "component", "service", "API", "layer", "wrapper" or "boundary".

- **Module**: anything with an interface and an implementation: a function, a class, a Python module, a package.
- **Interface**: what a caller must know to use the module: names, types, errors, ordering, telemetry it emits.
- **Implementation**: what the interface hides.
- **Depth**: how much implementation sits behind how little interface. A **deep** module hides a lot behind a small interface; a **shallow** module's interface is nearly as large as its implementation.
- **Seam**: a place where behavior can be swapped without editing the caller.
- **Adapter**: one implementation plugged into a seam.
- **Leverage**: how many callers one interface serves.
- **Locality**: how close together the code that changes together lives.

Principles:

- **Deletion test**: would deleting the module concentrate complexity in its callers, or just move it? "Concentrates" means the module earns its place.
- **The interface is the test surface.** `tests/unit/` mirrors `src/mcp_harness/` and gives each interface name its own test class, so a deeper module means fewer, stronger test classes.
- **One adapter is a hypothetical seam, two are a real one.** Propose a seam only for a concrete second implementation, such as the in-memory MCP transport in tests beside Streamable HTTP in production, or for an external boundary that needs isolation.

## Fixed decisions

This repo records its decisions as rules in the `AGENTS.md` guides and as module boundaries in the `[tool.tach]` section of `pyproject.toml`. Read the root `AGENTS.md`, the guide of every package you touch, `README.md` for the architecture and its domain terms, and `src/mcp_harness/contract.py` for the names the services share.

Use the domain terms of `README.md` and the contract (task, tool, event, skill, client agent, event agent, MCP server) to name modules: "the task store module", not "the TaskStore class" and not "the task service".

Don't re-litigate a guide rule or a Tach boundary, such as "agents talk to the server over MCP only" or "services share only `contract` and `telemetry`". Only surface a candidate that conflicts with one when the friction is real enough to reopen the rule, and mark the conflict in its card.

## Process

### 1. Explore

**Scope before you scan.** Deepening a module pays off by making future changes to it easier, so weight the parts of the codebase that changed recently. Decide where to look before you look:

- If the user named a direction (a module, a package, a pain point), take it and skip the inference below.
- Otherwise walk back a good stretch of `git log --oneline --stat` to find the hot spots, the files that keep changing together, and let those paths pull your attention first. If the changes are scattered with no clear hot spot, widen the net.

Then spawn a sub-agent with a fresh context window to walk the scoped code. Tell it to load the sibling `gitnexus` skill to map real callers and dependencies across each candidate seam, and to check the graph against the source and the history. Tell it to read the Logfire trace of an integration test that crosses the area (the sibling `telemetry-verification` skill says how to run and query one): the spans show the real call flow, the round trips and the modules a single task passes through. Don't give it rigid heuristics; have it explore and report where it felt friction:

- Where does understanding one concept require bouncing between many small modules?
- Where are modules **shallow**, with an interface nearly as complex as the implementation?
- Where have pure functions been extracted just for testability, while the real bugs hide in how they are called (no **locality**)?
- Where do tightly coupled modules leak across their seams?
- Which parts are hard to test through their current interface, so that tests reach for fakes, fixtures or many test classes to cover one behavior?

Apply the **deletion test** to anything that looks shallow.

If the repo is too young to show friction in the explored area, say what evidence is missing instead of inventing candidates.

### 2. Present candidates as an HTML report

Write a self-contained HTML file to the OS temp directory so nothing lands in the repo: resolve the directory from `$TMPDIR`, falling back to `/tmp`, and write `<tmpdir>/architecture-review-<timestamp>.html` so each run gets a fresh file. Open it with `open <path>` on macOS or `xdg-open <path>` on Linux, and give the user the absolute path.

The report uses Tailwind via CDN for layout and Mermaid via CDN for graph-shaped diagrams, mixed with hand-built divs and inline SVG for editorial visuals. Each candidate gets a before/after visualisation.

For each candidate, render a card with:

- **Files**: the files and modules involved.
- **Problem**: why the current architecture causes friction, with the evidence: the commits that changed together, the callers GitNexus found, the spans of the trace.
- **Solution**: plain English description of what would change.
- **Benefits**: in terms of locality and leverage, and how the tests in `tests/unit/` and `tests/integration/` would change.
- **Before / After diagram**: side by side.
- **Behavior check**: the public behavior, and the test or trace that proves it, that must survive the refactor.
- **Recommendation strength**: `Strong`, `Worth exploring` or `Speculative`, as a badge.

End the report with a **Top recommendation**: which candidate to tackle first and why.

See [HTML-REPORT.md](HTML-REPORT.md) for the scaffold, the diagram patterns and the style.

Do not propose interfaces yet. After the file is written, ask the user: "Which of these would you like to explore?"

### 3. Interview

Once the user picks a candidate, load the sibling `spec-interview` skill and run its deeper interview to walk the decision tree with the user: constraints, dependencies, the shape of the deepened module, what sits behind the seam, which tests survive and which telemetry stays contract.

Act on decisions as they crystallize:

- **Want to compare interfaces for the deepened module?** Design it twice: spawn two sub-agents with fresh context windows, each designing a different interface for the same module under the same constraints, then compare them with the user on depth, leverage, locality and test surface.
- **The user rejects the candidate for a reason a future review would need?** Offer to record it: "Want me to add this as a rule to the `AGENTS.md` guide of the package, so future architecture reviews don't re-suggest it?" A guide edit adds a rule, so it follows the root `AGENTS.md`'s rules for guides. Skip passing reasons ("not worth it right now") and self-evident ones.
- **The user accepts the candidate?** Hand it to the sibling `task-design` skill, or write a spec with `spec-interview` if the change needs one, and implement it test-first with the sibling `tdd` skill.
