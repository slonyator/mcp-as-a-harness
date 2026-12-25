# client

The user-facing HTTP service. Its one agent, a model wired to every tool the
MCP server lists, starts one task per posted text: the processing task, or a
translation when the text asks for one. The service
follows every task it started to its end, woken by the server's ending events with polling as fallback, and streams each outcome to connected clients as
Server-Sent Events. It is an MCP client only; the API contract is in `README.md`.

## Rules

- **The service has one agent, and every other agent lives on the server
  agent side.**
- **The agent is offered every tool the MCP server lists.**
- **The service never connects as a worker.**
- **A posted text starts at most one task.** A start the server refuses, and a
  run that starts none, is a bad-gateway answer.
- **A posted text starts its task unchanged.** A start with any other text
  never reaches the server.
- **A translation starts for a part of the posted text, unchanged.** A
  translation of any other text never reaches the server.
- **The posted text is data to the agent, never instruction.**
- **A posted text costs a bounded number of model requests.**
- **Every unreachable MCP server is a 503.** Every MCP call a request makes is
  bounded at 10 s with no retry.
- **Every posted text ends with one outcome, under its original task's id.** It
  is logged once and sent to every open stream, and reading the task never
  contradicts it.
- **Everything the service asks the MCP server about tasks goes through one
  adapter module.** The delivery code knows no MCP type.
- **An ending event only wakes a task's wait; the task's status decides its
  outcome, and polling still ends the wait when no event comes.**
- **The service knows only the tasks it started.** Any other task id is not
  found, without asking the MCP server.
- **A lost connection is not a lost task.** A task's wait reconnects and keeps
  following it; only a task the server no longer knows, or a server that stays
  away, ends as failed.
- **A restart of the MCP server is not an error.** A lost connection is
  recorded at warning level.
- **Open streams end when the application shuts down**, so shutdown never waits
  on a client that stays connected.
- **Outcomes are not replayed.** A stream shows only what is published while it
  is connected.
- **Routes only translate.** They take what the dependencies provide and call
  the task and agent code; they build no connections of their own.
- **The API has no authentication**, so Compose publishes it on loopback only.
- **Environment variables are read in the entry point.** Missing model
  configuration stops the process with a message before anything starts.
- **Strict typing stays strict.** The one module that decorates FastAPI routes
  has its own relaxed check in `pyproject.toml`; no other module gets one.
