# client_agent

The user-facing HTTP service. It turns posted text into tasks through an agent
limited to creating tasks, serves stored tasks, and streams every completed task
to connected clients as Server-Sent Events. It is an MCP client only; the API
contract is in `README.md`.

## Rules

- **The agent can create tasks and nothing else.** It sees only the create-task
  tool of the server, and a model run that creates no task is a bad-gateway
  answer, not a success.
- **Every unreachable MCP server is a 503**, never a 500 and never a hang.
  Connecting is bounded and retried, and a request waits for at most one round
  of attempts.
- **One listener follows completions for the whole application.** It fetches and
  logs each completed task once, whether or not an events stream is connected,
  and fans the task out to every open stream.
- **Everything the service asks the MCP server about completions goes through
  one adapter module.** The delivery code knows no MCP type, so a test swaps
  the adapter and never patches a module.
- **The listener resubscribes by itself after a server restart.** Any other
  failure of the listener ends it, and open streams end and new ones get a 503;
  the failure is logged, never swallowed.
- **A restart of the MCP server is not an error.** The loss of an event stream
  is recorded at warning level, so a restart leaves no error span or log.
- **Open streams end when the application shuts down**, so shutdown never waits
  on a client that stays connected.
- **Completions are not replayed.** A stream shows only what completes while it
  is connected.
- **Routes only translate.** They take what the dependencies provide and call
  the task and agent code; they build no connections of their own.
- **The API has no authentication**, so Compose publishes it on loopback only.
- **Environment variables are read in the entry point.** Missing model
  configuration stops the process with a message before anything starts.
- **Strict typing stays strict.** The one module that decorates FastAPI routes
  has its own relaxed check in `pyproject.toml`; no other module gets one.
