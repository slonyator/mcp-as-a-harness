# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and skills to agents, rather than exposing agents as tools. It follows
Philipp Schmid's [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027).

## Architecture

```mermaid
flowchart LR
    U[User] -->|HTTP| C[Client Agent]
    C -->|"tools/list; analyze_text as an MCP Task; tasks/get, tasks/cancel"| M[MCP Server]
    M -->|work.available, work.cancelled| S[Server / Event Agent]
    S -->|submit_result / report_failure, skills/list, skills/get| M
```

- **`client-agent`** is a FastAPI app with one PydanticAI agent, wired to every
  tool the MCP server lists. Per `POST /tasks` its model starts one
  `analyze_text` MCP Task for the posted text, or one `translate_text` Task
  when the text asks for a translation. The service follows every Task
  it starts to its end, woken by the ending events and polling `tasks/get` as
  fallback. One outcome per text is streamed to `/events`.
- **`mcp-server`** runs `analyze_text` as an MCP Task in an in-memory Docket
  store with 10 processing slots. It emits `work.available`, serves the skills
  and takes results back through `submit_result` or `report_failure`.
- **`server-agent`** subscribes to `work.available`, claims each Task through
  `claim_work`, lists the skills over MCP, has its model select one (a
  translation step takes the skill named after the step, without a selection),
  reads it, runs a PydanticAI agent on the event's description and hands the
  outcome back. It also follows `work.cancelled` and stops a cancelled task.
  Compose runs two, `worker-agent-1` and `worker-agent-2`; the server grants
  each Task, or each step of a translation, to one of them, and a translation's
  two steps go to different workers.

Both agents are MCP clients only. There are no direct agent-to-agent calls and
no `invoke_agent` tool. `tach` enforces that the three service modules import
only `contract` and `telemetry`. The paid e2e tier runs one event agent, and
two for the translation; the integration tier proves the race between two.

## MCP contract

| Tool | Input | Behavior |
|---|---|---|
| `analyze_text` | `description` | Task mode is `optional`: a client without the Tasks extension makes a plain call that waits for the result, and gets no ending event. The result is a `TaskResult`. The body waits for a hand-back for at most `RESULT_TIMEOUT_SECONDS`. |
| `translate_text` | `text`, `language` | Same task mode. Two steps, each announced as work of its own: `translation`, then `proofreading` under the id `{task_id}:proofreading`. The worker that handed back the translation is refused the proofreading. Cancelling the Task stops either step on a best-effort basis. The result is the proofread `Translation`, within one `RESULT_TIMEOUT_SECONDS` for both steps. |
| `claim_work` | `task_id`, `claimant` | Claims a waiting Task for one worker until the Task ends. Answers `granted`, `taken`, `not_waiting` or `excluded`. |
| `submit_result` | `task_id`, `result`, optional `claimant` | A claimed Task takes a hand-back only from its `claimant`; anyone else gets the tool error `task {task_id} is claimed by another worker`. An unclaimed analysis accepts an anonymous hand-back. Both translation steps require a worker ID, even without a prior claim. Any hand-back without a waiter returns the tool error `task {task_id} is not waiting`. |
| `report_failure` | `task_id`, `message`, optional `claimant` | Acknowledges the hand-back and ends the waiting MCP Task as `completed` with an error result. The client reports `failed` with the message as `error`. The same hand-back rules apply. |

- `claim_work`, `submit_result` and `report_failure` are listed to, and run for, only
  a session that declares the `io.github.mcp-harness/worker` extension. Any
  other session gets the tool error `{tool} is for workers only`.
- The MCP event `work.available` carries `{task_id, description}`. Its `event_id`
  equals `task_id`, which is the MCP Task ID, or for a plain call an id of its
  own that the Tasks extension cannot read or cancel. Work of a translation
  also carries `step` and `language`, and proofreading the `draft`. The
  `event_id` of proofreading is the step id `{task_id}:proofreading`, while
  status and cancellation use the id of the parent Task.
- A Task gets at most one ending event, once its final state is saved:
  `work.completed`, `work.failed` or `work.cancelled`, with payload `{task_id}`
  and `event_id` `{task_id}:ended`. A Task still running when the server stops
  may get none. It is a wake-up only; `tasks/get` is authoritative.
- Skills `task-processing` and `conversation-processing`, at
  `skill://{name}/SKILL.md`, each ask for a one-sentence summary and exactly
  three keywords. Skills `translation` and `proofreading` are named after the
  step they guide.
- The server uses the Tasks extension (`fastmcp-tasks`,
  `io.modelcontextprotocol/tasks`) and Events extension (`fastmcp-events`),
  with event push delivery over Streamable HTTP at `:8000/mcp`.
- `GET :8000/health` answers `200` with `{"status":"ok"}` once the server
  accepts requests. Compose probes it and starts both agents only when the
  server is healthy. Compose also probes the client agent's `GET /health`.
- `work.available` takes no subscription arguments: an `events/poll` or
  `events/stream` request for it with a non-empty `arguments` object is
  rejected with `INVALID_PARAMS` ("work.available takes no arguments").
- The MCP server accepts a `Host` header that is a loopback name, a name
  listed in `SERVER_ALLOWED_HOSTS`, or the address the connection arrived at.
  It answers any other with `421 Misdirected Request`, and a request with a
  non-allowed `Origin` with `403`, on `/mcp` and on `/health`. Compose lists
  `mcp-server`, the name the other services use.
- All state lives in memory.

## Client agent API

| Request | Response |
|---|---|
| `POST /tasks` with `{"text": "..."}` | `201` with `{"task_id": "..."}`. Blank text is `422`. A start the MCP server refuses or answers with an error, and a model run that starts no Task, is `502`, without a retry. An MCP server that cannot be reached or does not answer within the deadline is `503`. |
| `GET /tasks/{task_id}` | `200` with a snapshot containing `task_id`, `status` (`working\|completed\|failed\|cancelled`) and, when available, `result` (a summary and three keywords, or a translation) or `error` (the failure message). A text reads as working until its outcome is final. Unknown ID is `404` and an unavailable MCP server is `503`. |
| `DELETE /tasks/{task_id}` | `204` for a known Task, including one that has already ended. It stops a text that is still working. Unknown ID is `404` and an unavailable MCP server is `503`. |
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
| `MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. A deployment supplies a project write token through its secret store. |
| `CONNECT_ATTEMPTS` | Connection attempts, 1 s apart: at startup, and for each reconnect after the MCP server was lost. Also bounds how long the client follows a Task through an unresponsive server. Default 20. Leave unset rather than empty. |
| `WORKER_ID` | Optional. Names one event agent as its Logfire service and its agent, and starts its claimant, which ends in a random suffix. Compose sets it to `worker-agent-1` and `worker-agent-2`. Unset, the service is `server-agent`, the agent `worker-agent` and the claimant a random ID. |
| `RESULT_TIMEOUT_SECONDS` | How long the MCP server waits for a hand-back. Default 300 seconds. Accepted values are positive and below 900 seconds. Blank means the default. The MCP Task completes with an error result on timeout and the client reports it as `failed` with an `error`. |

## Run

```sh
cp .env.example .env
# Set MODEL and the matching provider key in .env
docker compose up --build -d --remove-orphans
docker compose logs -f worker-agent-1  # wait for "subscribed to work.available", then press Ctrl-C
# Any MCP client can now call analyze_text at http://127.0.0.1:8000/mcp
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

[`blog/REFERENCES.md`](blog/REFERENCES.md) lists the sources the demo builds on.

Non-goals: Code Mode, MCP Apps, OAuth deployment, webhook delivery, a database
and multimodal content. The demo assumes one trusted environment and implements
no authorization.
