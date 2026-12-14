---
name: wayfinder
description: "Plan an effort too big for one agent session as a map of decision tickets under .workspace/maps/, and resolve them one per session until the way to the destination is clear. Runs before spec-interview, orchestrator or chief-of-staff take over."
disable-model-invocation: true
---

A loose idea has arrived, too big for one agent session, and the way from here to the **destination** isn't visible yet. Wayfinding finds that way instead of charging at the destination. This skill charts the way as a **map** of **decision tickets** (questions whose resolution is a decision, not slices of a build) and works them one per session until the route is clear.

Naming the destination is the first act of charting, because it shapes every ticket. In this repo it is usually one of:

- **A spec** at `.workspace/tasks/<feature>/spec.md`, ready for `spec-review` and then `orchestrator` or `chief-of-staff`.
- **A rule** to add, drop or reverse in an `AGENTS.md` guide or a boundary in the `[tool.tach]` section of `pyproject.toml`, put to the user before anyone plans around it.
- **A change made in place**, such as a contract migration, when the map's Notes carry execution into the map.

## Plan, don't do

Wayfinder is **planning**. Each ticket resolves a decision, and the map is done when nothing is left to decide before someone does the thing. The pull to write code is the signal you have reached the edge of the map: hand off to the sibling skills (`spec-interview`, `spec-review`, `spec-to-tasks`, then `orchestrator` or `chief-of-staff`). Only an effort whose Notes say so carries execution into the map, and then each executing ticket still goes through `tdd` and `telemetry-verification`.

Never re-decide what the repo already fixes. The root `AGENTS.md`, the guide of every package the effort touches and the `[tool.tach]` section of `pyproject.toml` hold settled decisions, such as "agents talk to the server over MCP only" and "services share only `contract` and `telemetry`". A ticket reopens one only when the effort can't reach its destination without it, and says so in its Question.

## Refer by name

Every map and ticket has a **name**, its title. In everything the human reads (narration, the map's Decisions so far), refer to it by that name as a markdown link to its file, never by a bare number or file name.

## Where the map lives

Maps live in the main checkout's `.workspace/maps/`, which git ignores, so they stay local and every worktree of this checkout shares them. From a worktree, resolve the main checkout with `git rev-parse --path-format=absolute --git-common-dir` and take its parent; never write a map inside a worktree's own `.workspace/`.

```text
.workspace/maps/<effort>/
  map.md
  tickets/
    01-<slug>.md
    02-<slug>.md
  research/
    <slug>.md
```

The ticket number is its identity and its order: the frontier is read in ascending number. Numbers are never reused, including for closed tickets.

## The Map

`map.md` is an **index**, not a store. It lists the decisions made and links the tickets that hold their detail. A decision lives in exactly one place, its ticket. Open tickets are not listed: they are the files in `tickets/` whose status is `open`.

```markdown
# <effort name>

## Destination

<what reaching the end of this map looks like: the spec, rule or change this effort finds its way to. One or two lines; every session orients to it before choosing a ticket.>

## Notes

<the packages and guides involved; sibling skills every session should load; standing preferences for this effort; whether execution is in scope>

## Decisions so far

- YYYY-MM-DD [<closed ticket title>](tickets/NN-slug.md): <one-line gist of the answer>

## Not yet specified

<in-scope fog you can't ticket yet; see "Fog of war">

## Out of scope

- [<closed ticket title>](tickets/NN-slug.md): <gist and why it is past the destination>
```

## Tickets

Each ticket is one file in `tickets/`, its question sized to one agent session:

```markdown
# <ticket title>

- Type: research | prototype | interview | task
- Status: open | closed
- Claimed by: <session or worktree name, empty when unclaimed>
- Blocked by: [<title>](NN-slug.md), ...

## Question

<the decision or investigation this ticket resolves>
```

A session **claims** a ticket by writing its name into `Claimed by` **first**, before any work, so concurrent sessions skip it. A ticket is **unblocked** when every ticket in `Blocked by` is closed. The **frontier** is the open, unblocked, unclaimed tickets.

The answer is recorded on resolution as a `## Resolution` section, dated (see [Work through the map](#work-through-the-map)). Assets created while resolving a ticket (research notes, prototype branches, specs, Logfire traces) are linked from it, not pasted in.

## Ticket types

Every ticket is either **HITL** (worked with the user, who speaks for themselves) or **AFK** (driven by the agent alone). A HITL ticket resolves only through that live exchange; the agent never answers its own questions on the user's behalf.

- **Research** (AFK): surface a fact a decision waits on. Hand it to a subagent with a fresh context window and tell it where to look: the code through the sibling `gitnexus` skill, the runtime behavior through the Logfire trace of an integration test (the sibling `telemetry-verification` skill says how to run and query one), third-party docs and APIs through web fetches, the `.workspace/wiki/` pages through `index.md`. It writes its findings to `research/<slug>.md` with the commit it read the code at, and returns a summary.
- **Prototype** (HITL): answer "how should it behave" with something the user can run. Build it on a throwaway `prototype/<slug>` branch in its own worktree under `.workspace/worktrees/`, never merged and never pushed. Show it to the user through a test, a `make test-telemetry` trace or the running Compose stack, then link the branch from the ticket.
- **Interview** (HITL): the default. Load the sibling `spec-interview` skill in its deeper mode and interview the user on the ticket's question only. Name things with the domain terms of `README.md` and `src/mcp_harness/contract/` (task, tool, event, skill, client agent, event agent, MCP server).
- **Task** (HITL or AFK): work that must happen before a decision can be made, such as getting a Logfire read token, running a spike measurement, or checking an MCP SDK release. It earns its place by unblocking a decision, not by delivering the destination. The agent drives it alone where it can; otherwise it hands the user a precise checklist. The resolution records what was done and the facts later tickets depend on. Credentials stay in `.env` or the secret store, never in a ticket.

## Fog of war

The map is deliberately incomplete. Beyond the live tickets lies the **fog of war**: decisions you can tell are coming but can't yet pin down, because they hang on open questions. Resolving a ticket clears the fog ahead of it and graduates whatever is now specifiable into new tickets.

**Not yet specified** holds that dim view: the suspected question, the area to revisit. Everything in it is in scope, just not sharp enough to ticket.

**Fog or ticket?** Ask whether you can state the question precisely now, not whether you can answer it now.

- **Ticket** when the question is already sharp, even if it is blocked.
- **Not yet specified** when you can't phrase it that sharply yet. Don't pre-slice the fog into ticket-sized pieces; one patch may graduate into several tickets, or none.

Not yet specified excludes what is decided, what is already a ticket, and what is out of scope.

## Out of scope

The destination fixes the scope, so work beyond it is **out of scope**, not fog. It never graduates; it returns only if the destination is redrawn, and then as a new map.

When an existing ticket turns out to sit past the destination, set its status to `closed`, add a `## Resolution` that says it is out of scope and why, and add one line to **Out of scope**. It stays out of **Decisions so far**, which records the route actually walked.

## Invocation

Two modes. Either way, resolve **at most one ticket per session**, except research tickets, which run in parallel subagents.

### Chart the map

The user invokes with a loose idea.

1. **Name the destination.** Read the root `AGENTS.md`, `README.md` and the guides of the packages the idea touches, then interview the user (sibling `spec-interview`, deeper mode) until the destination and its scope are settled.
2. **Map the frontier.** Interview again, **breadth-first**: fan out across the whole space rather than deep on any one thread, surfacing the open decisions and the first steps takeable now. **If this surfaces no fog** and the whole journey fits one session, you don't need a map: stop and ask the user how to proceed, usually `spec-interview` or `chief-of-staff` directly.
3. **Create `map.md`**: Destination and Notes filled in, Decisions so far empty, the fog sketched into Not yet specified.
4. **Create the tickets you can specify now**, numbered in the order you'd take them, with their `Blocked by` links. Everything you can't specify yet stays in Not yet specified.
5. **Start the research subagents**, one per research ticket, in parallel. Each claims its ticket, writes `research/<slug>.md`, and you record the resolutions as **Work through the map** step 4 says.
6. Stop. Charting is one session's work and hand-resolves nothing else.

### Work through the map

The user invokes with a map (its folder or `map.md`). A ticket is optional: without one, you pick it.

1. Read `map.md` and the header block of every ticket, not every body.
2. Choose the ticket: the one the user named, or else the lowest-numbered frontier ticket. **Claim it** before any work.
3. Resolve it as its `Type` says. **Zoom as needed**: read the full body of related or closed tickets, the research notes they link, and load the sibling skills the Notes name. If in doubt, interview.
4. Record the resolution: append a dated `## Resolution` to the ticket, set its status to `closed`, and add a dated line to the map's Decisions so far. A claim about code cites the commit it was true at.
5. Add newly surfaced tickets; graduate any fog the answer made specifiable, removing each graduated patch from Not yet specified. Rule out of scope any ticket the answer puts past the destination. If the decision invalidates other tickets, rewrite or close them, saying why.
6. If the decision is a rule that should bind every agent, offer the user the guide edit; it lands in an `AGENTS.md` only through them. If the frontier is empty and Not yet specified is clear, the way is clear: tell the user and name the hand-off skill for the destination.

Other sessions may be working unblocked tickets in parallel, so re-read a ticket's header right before you claim or close it.
