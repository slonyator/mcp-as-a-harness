# client

The user-facing HTTP service. It turns posted text into MCP Tasks through an
agent limited to starting them, follows every task it started to its end,
woken by the server's ending events with polling as fallback, has a model review
each completed result, and streams each outcome to connected clients as
Server-Sent Events. It is an MCP client only; the API contract is in `README.md`.

## Rules

- **The starting model can only start the processing task; the reviewing model
  has no tool.** Starting returns at once, and a run that starts no task is a
  bad-gateway answer.
- **Every unreachable MCP server is a 503.** Every MCP call a request makes is
  bounded at 10 s with no retry.
- **Every posted text ends with one outcome, under its original task's id.** It
  is logged once and sent to every open stream, and reading the task never
  contradicts it.
- **A completed result is reviewed once, and a revision is never reviewed.** A
  review or revision that fails ends the text as failed.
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
