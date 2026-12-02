# mcp_server

The MCP server over Streamable HTTP. It exposes the task tools, the typed
events and the `task-processing` skill, keeps task state in memory and creates
one autonomous task with an internal timer. The tool, event and skill contract
is in `README.md` and `src/mcp_harness/contract.py`.

## Rules

- **The server exposes tools, events and a skill, never agents.** There is no
  tool that invokes an agent.
- **Task state is in memory and isolated per server instance.** Nothing is
  persisted, and one factory call builds one independent server.
- **A task completes once.** The first result wins, repeated completions return
  it, and `task.completed` is emitted once.
- **Every task is created through one path**, whether a client or the timer asks
  for it, so each creation emits `task.created` and logs its source.
- **An unknown task id is a tool error result, not a raised exception.** An
  expected lookup miss records no server exception and no error log; the
  advertised output schema stays that of a task.
- **Events carry the task id only.** The task itself is read through the tools.
- **The timer fires at most once per server process**, is cancelled on shutdown,
  and an invalid delay stops the process with a message naming the variable.
- **The skill is a directory the server serves as it is.** Its text is the
  contract with the event agent: a one-sentence summary and exactly three
  keywords.
- **The server listens on loopback unless Compose says otherwise.**
