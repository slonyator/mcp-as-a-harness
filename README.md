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
| `process_task` | `description` | Task mode is `required`. The result is a `TaskResult`. The body waits for a hand-back for at most `MCP_HARNESS_RESULT_TIMEOUT_SECONDS`. |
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
`MCP_HARNESS_MODEL` and the provider key, and run:

```sh
uv run --locked --all-extras python -m mcp_harness.client
```

The process reads its environment, not `.env`.

## Development

```sh
uv sync --locked --all-extras
make check
```

`make check` runs lint, four type checkers, `tach`, `deptry` and pytest with 100%
branch coverage. It makes no network or paid-model calls.

### Real-model end-to-end test

```sh
make e2e
```

This opt-in, paid tier builds the real Compose stack. Its three modules cover
completion with a real summary and three keywords, restart of `mcp-server` and
`server-agent` while a client stream stays open, and cancellation with the
event agent stopped. The e2e project sets a 60 s hand-back timeout and the run
prints the unique Logfire test run ID carried by the three services; pytest sends no telemetry of its own.
It needs Docker and a `.env` with a real provider key. A worktree needs its own
`.env` or a symlink. `make check` never runs this tier.

## Configuration

Copy `.env.example` to `.env` (git-ignored). Never commit keys.

| Variable | Meaning |
|---|---|
| `MCP_HARNESS_MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. `test` runs offline with placeholder output. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. |
| `MCP_HARNESS_CONNECT_ATTEMPTS` | Connection attempts, 1 s apart: at startup, and for each reconnect after the MCP server was lost. Also bounds how long the client follows a Task through an unresponsive server. Default 20. Leave unset rather than empty. |
| `MCP_HARNESS_RESULT_TIMEOUT_SECONDS` | How long the MCP server waits for a hand-back. Default 300 seconds. Accepted values are positive and below 900 seconds. Blank means the default. The MCP Task completes with an error result on timeout and the client reports it as `failed` with an `error`. |
| `MCP_HARNESS_MCP_URL` | Set by Compose to `http://mcp-server:8000/mcp`. |
| `MCP_HARNESS_CLIENT_HOST` | Client API bind address. Default `127.0.0.1`; set by Compose to `0.0.0.0`. |
| `MCP_HARNESS_CLIENT_PORT` | Client API port. Default `8001`; Compose publishes it on `127.0.0.1:8001`. |
| `MCP_HARNESS_HOST` | Set by Compose to `0.0.0.0` for `mcp-server`. |

## Run and verify

```sh
cp .env.example .env
# Set MCP_HARNESS_MODEL and the matching provider key in .env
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

## Manual acceptance checks

1. **Three services.** `docker compose ps --services --status running` lists
   exactly `client-agent`, `mcp-server` and `server-agent`.
2. **Client scenario.** With `curl -N http://127.0.0.1:8001/events` running,
   post a sentence. The response is `201` with `task_id` and `reply`; the event
   stream then shows `event: task.completed`, the snapshot with the `result` summary and three
   keywords as `data`, and `id: <task_id>`. Use the ID from the POST response
   to find the ordered log lines.

   ```sh
   task_id='PASTE_ID_FROM_POST_RESPONSE'
   docker compose logs --no-color --no-log-prefix --timestamps | LC_ALL=C sort |
     grep -E -- "task created $task_id|event received task[.]created $task_id|skill loaded skill://task-processing/SKILL[.]md for $task_id|agent run $task_id|task completed $task_id|task result $task_id"
   ```

   Expected, in order: `task created <id>`,
   `event received task.created <id>`,
   `skill loaded skill://task-processing/SKILL.md for <id>`, `agent run <id>`,
   `task completed <id>`, `task result <id>`. The client logs `task result` once
   per completion, whether or not a stream is connected.
3. **MCP server restart.** With `curl -N http://127.0.0.1:8001/events` running,
   restart the two services behind the client agent and check the newly started
   event agent's logs.

   ```sh
   docker compose restart mcp-server server-agent
   worker_id=$(docker compose ps -q server-agent)
   worker_started_at=$(docker inspect --format '{{.State.StartedAt}}' "$worker_id")
   docker compose logs -f --since "$worker_started_at" server-agent
   ```

   Once that log shows `subscribed to task.created`, post a sentence. The
   same open stream shows `task.completed` and the client log shows
   `task result <id>` once. The client agent keeps its original uptime.

With `MCP_HARNESS_MODEL=test` the result has summary `a` and keywords `a`, `a`,
`a`. Real summaries and keywords need a provider key.

## Known limitations

- At most 10 Tasks are processed at once. More stay `working` until a slot frees.
- Results reach `/events` up to about 5 s after the hand-back, the poll interval.
- A followed Task is reported as "MCP server unreachable" only after the
  connect attempts run out. With 20 attempts by default, up to 10 s per
  request or handshake, and 1 s between attempts, this can take several
  minutes. Unanswered handshakes in one reconnect round and repeated
  unanswered polls after successful handshakes exhaust the budget differently.
- A hand-back just after a `DELETE` acknowledgement may still leave a
  `task completed` log on the server. The Task reads `cancelled`.
- Stopping or restarting the MCP server loses its Tasks. While it is down,
  `GET /tasks/{task_id}` and `DELETE /tasks/{task_id}` answer `503`. When a
  replacement reports the Task missing, the client emits `task.failed` with
  "MCP server lost the task", and a read answers `404`. If the server remains
  unreachable until the reconnect budget runs out, the client emits
  `task.failed` with "MCP server unreachable".
- A `task.created` missed while the event agent is disconnected is not replayed
  on a fresh subscription. The Task waits for the hand-back deadline and ends
  `failed`. While the session survives, the event agent resumes from its cursor.
- The client API has no authentication. Keep it on loopback or a trusted
  network. Every `POST /tasks` calls the model. MCP Tasks share an anonymous
  scope on the server, so possession of a Task ID grants access to that Task.
- `/events` only delivers outcomes published during the connection, even when
  the caller supplies `Last-Event-ID`.
- The event agent tries `MCP_HARNESS_CONNECT_ATTEMPTS` times, 1 s apart, to
  replace its connection. Once the attempts run out it exits and Compose
  restarts it (`restart: on-failure`).
