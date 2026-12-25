# mcp_server

The MCP server over Streamable HTTP. It runs the processing tool and the
translation tool, each as an MCP Task or as a plain call, announces a
translation as two steps of work, grants claims on waiting tasks, takes results back through the
hand-back tools, emits `work.available` and an ending event for each task that
ends while it runs, serves the skills under
`src/mcp_harness/mcp_server/skills/` and answers a health probe over plain
HTTP; waiting tasks live in memory. The tool, event and skill contract is in
`README.md` and `src/mcp_harness/contract/`.

## Rules

- **The server exposes tools, events and a skill, never agents.** There is no
  tool that invokes an agent.
- **Task state is in memory and isolated per server instance.** Nothing is
  persisted, and one factory call builds one independent server.
- **The processing tool answers every client with the same result.** A client
  that cannot run tasks waits for it in a plain call, within the same bound.
- **A waiting task has at most one claimant, until the task ends.** Losing a
  claim is an answer, not an error.
- **A claimed task takes a hand-back only from its claimant, an unclaimed
  analysis takes the first from anyone.** A later or unknown hand-back is
  a tool error result, not a raised exception, and records no error.
- **The worker tools are for worker sessions only.** Any other session is
  listed none of them, and its call of one is a tool error result that changes
  no task and records no error.
- **A translation is two steps, and the second is announced only once the
  first is handed back.** The call returns the second step's result.
- **The worker that handed back a step is refused the next one.** Its claim
  is an answer, its hand-back a tool error result, and neither records an
  error.
- **Translation steps require a worker identity on every hand-back.**
- **A step takes only the kind of result it waits for.**
- **One bound holds for all steps of a call.**
- **A waiting task is bounded.** It ends with an error when no hand-back arrives
  in time; an invalid bound stops the process with a message naming the
  variable.
- **The created event carries everything the event agent needs.** No task state
  is read back through a tool.
- **A task's end is announced at most once, after its final state is saved.**
  The announcement names the task and how it ended; the task's status stays the
  authoritative read. A task still running when the server stops may get none,
  and records no error.
- **The skill is a directory the server serves as it is.** Its text is the
  contract with the event agent: a one-sentence summary and exactly three
  keywords, or for the skill of a translation step the translation.
- **The skill of a step is named after the step.**
- **Every skill names the tools it sits beside.**
- **The server listens on loopback unless Compose says otherwise.**
- **The server has no authentication**, so Compose publishes it on loopback only.
