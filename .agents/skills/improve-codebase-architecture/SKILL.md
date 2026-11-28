---
name: improve-codebase-architecture
description: "Find evidence-backed architecture improvements that localize change, simplify public interfaces, and improve testability. Use for architecture reviews or refactor discovery."
---

# Improve codebase architecture

Start with the user's pain point or use recent history to find code that changes together. Read relevant design decisions, domain terms, and Tach boundaries when present. Trace an actual call or change across modules and identify where callers have to know too much, ownership is split, or behavior is hard to test through a stable interface.

Use the sibling GitNexus skill to map real callers and dependencies across the candidate boundary. Check the graph against source and history before proposing a change.

For a shallow module, ask where its complexity would go if removed. Keep modules that hide meaningful complexity behind a usable interface. Consider combining modules when callers repeatedly have to coordinate them. Introduce an adapter seam when there is a concrete alternate implementation or an external boundary that needs isolation.

Present the strongest candidates with affected files, observed friction, the proposed ownership and interface change, migration risk, and a public behavior check that should survive the refactor. Use a before-and-after diagram when the dependency change is easier to see than to describe. Recommend one candidate based on demonstrated friction and expected change locality. If the repo is too early to show meaningful friction, say what evidence is missing.

When the user selects a candidate, flesh out the design with task-design or write a spec if the change needs one. Record design decisions in existing architecture docs when requested.
