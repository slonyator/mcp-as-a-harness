# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and a skill to agents, rather than exposing agents as tools. It follows
Philipp Schmid's [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027).

## Architecture

```mermaid
flowchart TD
    U[User] -->|HTTP| C[Client Agent — FastAPI + PydanticAI]
    C -->|"process_task as an MCP Task; tasks/get, tasks/cancel"| M[MCP Server — FastMCP]
    M -->|task.created| S[Server / Event Agent — PydanticAI]
    S -->|complete_task / fail_task, skill discovery| M
```

- **`client-agent`** is a FastAPI app. Its PydanticAI agent can only call
  `process_task` and starts one MCP Task per successful `POST /tasks`. The
  service follows every Task it starts to its end and streams the outcomes
  to `/events`.
- **`mcp-server`** runs `process_task` as an MCP Task in an in-memory Docket
  store with 10 processing slots. It emits `task.created`, serves the skill
  and takes results back through `complete_task` or `fail_task`.
- **`server-agent`** subscribes to `task.created`, loads the skill over MCP,
  runs a PydanticAI agent on the event's description and hands the outcome back.

Both agents are MCP clients only. There are no direct agent-to-agent calls and
no `invoke_agent` tool. `tach` enforces that the three service modules import
only `contract` and `telemetry`.

## MCP contract

| Tool | Input | Behavior |
|---|---|---|
| `process_task` | `description` | Task mode is `required`. The result is a `TaskResult`. The body waits for a hand-back for at most `RESULT_TIMEOUT_SECONDS`. |
| `complete_task` | `task_id`, `result` | The first hand-back for a waiting Task wins. Any hand-back without a waiter returns the tool error `task {task_id} is not waiting`. |
| `fail_task` | `task_id`, `message` | Acknowledges the hand-back and ends the waiting MCP Task as `completed` with an error result. The client reports `failed` with the message as `error`. The same first-hand-back rule applies. |

- The MCP event `task.created` carries `{task_id, description}`. Its `event_id`
  equals `task_id`, and the MCP Task ID is the only work ID.
- Skill `task-processing` at `skill://task-processing/SKILL.md` asks for a
  one-sentence summary and exactly three keywords.
- The server uses the experimental Tasks extension (`fastmcp-tasks 4.2.6`,
  SEP-2663, `io.modelcontextprotocol/tasks`) and Events extension
  (`fastmcp-events 4.2.6`, SEP-3415), with event push delivery over Streamable
  HTTP at `:8000/mcp`.
- All state lives in memory.

## Client agent API

| Request | Response |
|---|---|
| `POST /tasks` with `{"text": "..."}` | `201` with `{"task_id": "...", "reply": "..."}`, where `reply` is `null` when the model's reply failed after the Task started. Blank text is `422`. A run that starts no task is `502`, including one whose every start the server rejected. An MCP server that cannot be reached before a Task starts is `503`. |
| `GET /tasks/{task_id}` | `200` with a snapshot containing `task_id`, `status` (`working\|completed\|failed\|cancelled`) and, when available, `result` (a summary and three keywords) or `error` (the failure message). Unknown ID is `404` and an unavailable MCP server is `503`. |
| `DELETE /tasks/{task_id}` | `204` for a known Task, including one that has already ended. Unknown ID is `404` and an unavailable MCP server is `503`. |
| `GET /events` | Server-Sent Events with frames `task.completed\|task.failed\|task.cancelled`. Each `id` is the Task ID and `data` is the GET snapshot, so a failure carries `error`. The stream stays open through MCP outages, has no replay and ends when the client agent shuts down. |

A Task cancelled while waiting for a processing slot never reaches the event
agent. Each MCP call made by an HTTP request has a 10 s deadline and no retry.
POST model time is outside those deadlines. A read or cancel has one 10 s
deadline that includes waiting for the connection.

**`POST /tasks` is not idempotent.** After a `503` the Task may still exist,
and retrying the POST may create a second one.

The interactive API documentation is at `http://127.0.0.1:8001/docs`. To run the
client agent without Compose, start the MCP server, export
`MODEL` and the provider key, and run:

```sh
uv run --locked --all-extras python -m mcp_harness.client
```

The process reads its environment, not `.env`.

## Configuration

Copy `.env.example` to `.env` (git-ignored). Never commit keys.

| Variable | Meaning |
|---|---|
| `MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. `test` runs offline with placeholder output. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. A deployment supplies a project write token through its secret store. |
| `CONNECT_ATTEMPTS` | Connection attempts, 1 s apart: at startup, and for each reconnect after the MCP server was lost. Also bounds how long the client follows a Task through an unresponsive server. Default 20. Leave unset rather than empty. |
| `RESULT_TIMEOUT_SECONDS` | How long the MCP server waits for a hand-back. Default 300 seconds. Accepted values are positive and below 900 seconds. Blank means the default. The MCP Task completes with an error result on timeout and the client reports it as `failed` with an `error`. |
| `MCP_URL` | Set by Compose to `http://mcp-server:8000/mcp`. |
| `CLIENT_HOST` | Client API bind address. Default `127.0.0.1`; set by Compose to `0.0.0.0`. |
| `CLIENT_PORT` | Client API port. Default `8001`; Compose publishes it on `127.0.0.1:8001`. |
| `SERVER_HOST` | MCP server bind address. Default `127.0.0.1`; set by Compose to `0.0.0.0`. |

## Run

```sh
cp .env.example .env
# Set MODEL and the matching provider key in .env
docker compose up --build -d
curl -N http://127.0.0.1:8001/events   # keep open to watch results
# In another terminal:
curl -s http://127.0.0.1:8001/tasks \
  -H 'content-type: application/json' \
  -d '{"text": "MCP lets agents share tools, events and skills."}'
# Copy the returned task_id before running these commands.
task_id='PASTE_ID_FROM_POST_RESPONSE'
curl -s "http://127.0.0.1:8001/tasks/$task_id"
curl -s -X DELETE "http://127.0.0.1:8001/tasks/$task_id"
docker compose logs -f
```

Clean up with `docker compose down --rmi local`.

`make check` runs every offline check; `AGENTS.md` and `tests/AGENTS.md` cover
development and the test tiers.
