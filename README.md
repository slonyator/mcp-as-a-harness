# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and skills to agents, rather than exposing agents as tools. It follows
Philipp Schmid's [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027).

## Architecture

```mermaid
flowchart LR
    U[User] -->|HTTP| C[Client Agent]
    C -->|"process_task and revise_task as MCP Tasks; tasks/get, tasks/cancel"| M[MCP Server]
    M -->|task.created, task.cancelled| S[Server / Event Agent]
    S -->|complete_task / fail_task, skills/list, skills/get| M
```

- **`client-agent`** is a FastAPI app. It starts one `process_task` MCP Task with
  the posted text per successful `POST /tasks`. The
  service follows every Task it starts to its end, woken by the ending
  events and polling `tasks/get` as fallback. Its model then reviews a
  completed result against the posted text and accepts it or asks for one
  revision through `revise_task`. One outcome per text is streamed to
  `/events`.
- **`mcp-server`** runs `process_task` as an MCP Task in an in-memory Docket
  store with 10 processing slots. It emits `task.created`, serves the skills
  and takes results back through `complete_task` or `fail_task`.
- **`server-agent`** subscribes to `task.created`, claims each Task through
  `claim_task`, lists the skills over MCP, has its model select one, reads it,
  runs a PydanticAI agent on the event's description and hands the outcome
  back. It also follows `task.cancelled` and stops a cancelled task. Compose
  runs two; each Task is processed by the one the server grants it to, and the
  other skips it.

Both agents are MCP clients only. There are no direct agent-to-agent calls and
no `invoke_agent` tool. `tach` enforces that the three service modules import
only `contract` and `telemetry`. The paid e2e tier runs one event agent; the
integration tier proves the race between two.

## MCP contract

| Tool | Input | Behavior |
|---|---|---|
| `process_task` | `description` | Task mode is `required`. The result is a `TaskResult`. The body waits for a hand-back for at most `RESULT_TIMEOUT_SECONDS`. |
| `revise_task` | `task_id`, `feedback` | Task mode is `required`. The result is a `TaskResult`. Revises one completed `process_task` Task once, as a new Task linked to it. A Task that cannot be revised ends with a tool error. |
| `claim_task` | `task_id`, `claimant` | Claims a waiting Task for one worker until the Task ends. Answers `granted`, `taken` or `not_waiting`. |
| `complete_task` | `task_id`, `result`, optional `claimant` | A claimed Task takes a hand-back only from its `claimant`; anyone else gets the tool error `task {task_id} is claimed by another worker`. An unclaimed Task takes the first hand-back from anyone. Any hand-back without a waiter returns the tool error `task {task_id} is not waiting`. |
| `fail_task` | `task_id`, `message`, optional `claimant` | Acknowledges the hand-back and ends the waiting MCP Task as `completed` with an error result. The client reports `failed` with the message as `error`. The same hand-back rules apply. |

- The MCP event `task.created` carries `{task_id, description}` and, for a
  revision, `revision` with `original_task_id`, `original_result` and
  `feedback`. Its `event_id` equals `task_id`, and the MCP Task ID is the only work ID.
- A Task gets at most one ending event, once its final state is saved:
  `task.completed`, `task.failed` or `task.cancelled`, with payload `{task_id}`
  and `event_id` `{task_id}:ended`. A Task still running when the server stops
  may get none. It is a wake-up only; `tasks/get` is authoritative.
- Skills `task-processing` and `conversation-processing`, at
  `skill://{name}/SKILL.md`, each ask for a one-sentence summary and exactly
  three keywords.
- The server uses the Tasks extension (`fastmcp-tasks`,
  `io.modelcontextprotocol/tasks`) and Events extension (`fastmcp-events`),
  with event push delivery over Streamable HTTP at `:8000/mcp`.
- `GET :8000/health` answers `200` with `{"status":"ok"}` once the server
  accepts requests. Compose probes it and starts both agents only when the
  server is healthy. Compose also probes the client agent's `GET /health`.
- `task.created` takes no subscription arguments: an `events/poll` or
  `events/stream` request for it with a non-empty `arguments` object is
  rejected with `INVALID_PARAMS` ("task.created takes no arguments").
- Bound to a loopback address, as by default, the MCP server answers a request
  whose `Host` header is not a loopback name with `421 Misdirected Request`, on
  `/mcp` and on `/health`, and a request with a non-loopback `Origin` with
  `403`. Bound to `0.0.0.0`, as in Compose, it applies no such check.
- All state lives in memory.

## Client agent API

| Request | Response |
|---|---|
| `POST /tasks` with `{"text": "..."}` | `201` with `{"task_id": "..."}`. Blank text is `422`. A start the MCP server refuses or answers with an error is `502`, without a retry. An MCP server that cannot be reached or does not answer within the deadline is `503`. |
| `GET /tasks/{task_id}` | `200` with a snapshot containing `task_id`, `status` (`working\|completed\|failed\|cancelled`) and, when available, `result` (a summary and three keywords) or `error` (the failure message). A text reads as working until its outcome is final. Unknown ID is `404` and an unavailable MCP server is `503`. |
| `DELETE /tasks/{task_id}` | `204` for a known Task, including one that has already ended. It stops a text that is still working, its review and its revision included. Unknown ID is `404` and an unavailable MCP server is `503`. |
| `GET /health` | `200` with `{"status":"ok"}` when the MCP server answers its own `GET /health` within a 2 s deadline with no retry. Otherwise `503` with `{"detail": "MCP server unavailable"}`. A health request leaves no span or log in Logfire. |
| `GET /events` | Server-Sent Events with frames `task.completed\|task.failed\|task.cancelled`. Each `id` is the Task ID and `data` is the GET snapshot, so a failure carries `error`. The stream stays open through MCP outages, has no replay and ends when the client agent shuts down. Each posted text gets one frame, once its outcome is final. |

A Task cancelled while waiting for a processing slot never reaches the event
agent. Each MCP call made by an HTTP request has a 10 s deadline and no retry.
A start, read or cancel has one 10 s deadline that includes waiting for the
connection.

**`POST /tasks` is not idempotent.** After a `503` the Task may still exist,
and retrying the POST may create a second one.

## Configuration

Copy `.env.example` to `.env` (git-ignored). Never commit keys.

| Variable | Meaning |
|---|---|
| `MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. `test` runs offline with placeholder output. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. A deployment supplies a project write token through its secret store. |
| `CONNECT_ATTEMPTS` | Connection attempts, 1 s apart: at startup, and for each reconnect after the MCP server was lost. Also bounds how long the client follows a Task through an unresponsive server. Default 20. Leave unset rather than empty. |
| `RESULT_TIMEOUT_SECONDS` | How long the MCP server waits for a hand-back. Default 300 seconds. Accepted values are positive and below 900 seconds. Blank means the default. The MCP Task completes with an error result on timeout and the client reports it as `failed` with an `error`. |

## Run

```sh
cp .env.example .env
# Set MODEL and the matching provider key in .env
docker compose up --build -d
docker compose logs -f server-agent    # wait for "subscribed to task.created", then press Ctrl-C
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

[`REFERENCES.md`](REFERENCES.md) lists the sources the demo builds on.

Non-goals: Code Mode, MCP Apps, OAuth deployment, webhook delivery, a database
and multimodal content. The demo assumes one trusted environment and implements
no authorization.
