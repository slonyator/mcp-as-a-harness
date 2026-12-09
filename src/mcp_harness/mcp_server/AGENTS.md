# mcp_server

The MCP server over Streamable HTTP. It exposes the task tools, the typed
events and the `task-processing` skill, keeps task state in memory. The tool,
event and skill contract is in `README.md` and `src/mcp_harness/contract.py`.

## Rules

- **The server exposes tools, events and a skill, never agents.** There is no
  tool that invokes an agent.
- **Task state is in memory and isolated per server instance.** Nothing is
  persisted, and one factory call builds one independent server.
- **The processing tool runs only as an MCP Task.** A client that cannot run
  tasks gets an error, never a blocking call.
- **A waiting task takes the first hand-back.** A later or unknown hand-back is
  a tool error result, not a raised exception, and records no error.
- **A waiting task is bounded.** It ends with an error when no hand-back arrives
  in time; an invalid bound stops the process with a message naming the
  variable.
- **A task completes once.** The first result wins, repeated completions return
  it, and `task.completed` is emitted once.
- **An unknown task id is a tool error result, not a raised exception.** An
  expected lookup miss records no server exception and no error log; the
  advertised output schema stays that of a task.
- **The skill is a directory the server serves as it is.** Its text is the
  contract with the event agent: a one-sentence summary and exactly three
  keywords.
- **The server listens on loopback unless Compose says otherwise.**
