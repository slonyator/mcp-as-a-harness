# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and a skill to agents, rather than exposing agents as tools. It follows
Philipp Schmid's [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027).

## Architecture

```mermaid
flowchart TD
    U[User] -->|HTTP| C[Client Agent — FastAPI + PydanticAI]
    C -->|Tool calls and skill discovery| M[MCP Server — FastMCP]
    M -->|task.completed| C
    M -->|task.created| S[Server / Event Agent — PydanticAI]
    S -->|Tool calls and skill discovery| M
    T[Internal timer] -->|Creates task| M
```

- **`client-agent`:** FastAPI app. A PydanticAI agent, limited to
  `create_task`, turns each posted text into a task. One listener fetches and
  logs each `task.completed` result once and streams it to every connected
  `/events` client.
- **`mcp-server`:** exposes tools, typed events and a skill, keeps task state in
  memory and creates one autonomous task with an internal timer.
- **`server-agent`:** subscribes to `task.created`, loads the skill over MCP and
  runs a PydanticAI agent for each task.

Both agents are MCP clients only. There are no direct agent-to-agent calls and
no `invoke_agent` tool. `tach` enforces that the three service modules import
only `contract` and `telemetry`.

## MCP contract

| Tool | Input | Behavior |
|---|---|---|
| `create_task` | `description` | Stores a pending task and emits `task.created`. |
| `get_task` | `task_id` | Returns the task; unknown ID is a tool error result (`isError`), not a server exception. |
| `complete_task` | `task_id`, `result` | First result wins and emits `task.completed` once. |

- Events `task.created` and `task.completed` carry `task_id` only.
- Skill `task-processing` at `skill://task-processing/SKILL.md`: a one-sentence
  summary and exactly three keywords.
- State is an in-memory dictionary. Nothing is persisted.
- The Events extension is experimental (`fastmcp-events 4.2.6`, SEP-3415), with
  push delivery over Streamable HTTP at `:8000/mcp`.

## Client agent API

| Request | Response |
|---|---|
| `POST /tasks` with `{"text": "..."}` | `201` with `{"task_id": "...", "reply": "..."}`. Blank text is `422`; a model run that creates no task is `502`. |
| `GET /tasks/{task_id}` | The task: `task_id`, `description`, `status` and `result`. Unknown ID is `404`; an unreachable MCP server is `503`. |
| `GET /events` | Server-Sent Events: one `task.completed` event (`id` is the task ID, `data` the task) for every task completed while connected. The stream ends when the client agent shuts down, the MCP server goes away or the completion listener fails. An unreachable MCP server is `503`, and so is a failed listener. |

The interactive API documentation is at `http://127.0.0.1:8001/docs`. To run the
client agent without Compose, start the MCP server, export
`MCP_HARNESS_MODEL` and the provider key, and run:

```sh
uv run --locked --all-extras python -m mcp_harness.client_agent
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

Opt-in and paid: builds the Compose stack in a throwaway project, posts a
sentence to the real client API and checks the streamed and stored task, the
summary, the three keywords and the timer task, using the real model. It needs
Docker and a `.env` with a real provider key. `make check` never runs it.

## Configuration

Copy `.env.example` to `.env` (git-ignored). Never commit keys.

| Variable | Meaning |
|---|---|
| `MCP_HARNESS_MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. `test` runs offline with placeholder output. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. |
| `MCP_HARNESS_CONNECT_ATTEMPTS` | Connection attempts, 1 s apart: at startup, and for each reconnect of the client agent. Default 20. Leave unset rather than empty. |
| `MCP_HARNESS_AUTONOMOUS_DELAY_SECONDS` | Timer delay. Default 30. |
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
curl -s http://127.0.0.1:8001/tasks/<task_id>
docker compose logs -f
```

Autonomous scenario without the client:

```sh
docker compose stop client-agent
docker compose restart mcp-server server-agent
```

Clean up with `docker compose down --rmi local`.

## Manual acceptance checks

1. **Three services.** `docker compose ps --services --status running` lists
   exactly `client-agent`, `mcp-server` and `server-agent`.
2. **Client scenario.** With `curl -N http://127.0.0.1:8001/events` running,
   post a sentence. The response is `201` with `task_id` and `reply`; the event
   stream then shows `event: task.completed`, the task with its summary and three
   keywords as `data`, and `id: <task_id>`. Find the ID and the ordered log
   lines:

   ```sh
   ID=$(docker compose logs --no-color mcp-server | grep -o 'task created [0-9a-f]\{32\} source=client' | tail -1 | cut -d' ' -f3)
   docker compose logs --no-color -t | sort -k3,3 | grep -E "task created $ID source=client|event received task.created $ID|skill loaded skill://task-processing/SKILL.md for $ID|agent run $ID|task completed $ID|task result $ID"
   ```

   Expected, in order: `task created <id> source=client`,
   `event received task.created <id>`,
   `skill loaded skill://task-processing/SKILL.md for <id>`, `agent run <id>`,
   `task completed <id>`, `task result <id>`. The client logs `task result` once
   per completion, whether or not a stream is connected. The timer task also
   appears on a stream connected within about 30 s of `up`; filter by `$ID`.
3. **Autonomous scenario.** After the stop and restart above, wait about 40 s:

   ```sh
   T0=$(date -u +%FT%TZ)   # take this before the restart
   docker compose logs --no-color -t --since "$T0" mcp-server server-agent | sort -k3,3 | grep -E "subscribed to task.created|task created [0-9a-f]{32} source=timer|event received|skill loaded|agent run [0-9a-f]|task completed"
   ```

   `subscribed to task.created` comes before `task created <id> source=timer`,
   followed by the same five-line sequence through `task completed <id>`, with no
   user input.
4. **MCP server restart.** With `curl -N http://127.0.0.1:8001/events` running,
   restart the two services behind the client agent:

   ```sh
   docker compose restart mcp-server server-agent
   ```

   The `curl` ends. Run it again and post a sentence: the stream shows the
   `task.completed` event, and `docker compose logs client-agent` shows
   `task result <id>` once. `docker compose ps` shows that `client-agent` was not
   restarted (its uptime is longer than the other two).

Verification notes: with `MCP_HARNESS_MODEL=test` the result has summary `a`
and keywords `a`, `a`, `a`. Real summaries and keywords need a
provider key (R1/R2 not verified: no provider key).

## Known limitations

- A `task.created` emitted while the event agent is disconnected is not replayed
  after a fresh subscription. Within one process the agent resumes from its last
  cursor.
- State is lost on restart.
- The client API has no authentication. Keep it on loopback or a trusted
  network; every `POST /tasks` calls the model.
- `/events` does not replay completions from before the connection, including
  after a reconnect with `Last-Event-ID`.
- Open `/events` streams end when the MCP server goes away, with no error
  event.
- The client agent reconnects on the next `GET /tasks/{task_id}` or
  `GET /events`, and its completion listener resubscribes by itself, trying
  again every `MCP_HARNESS_CONNECT_ATTEMPTS` attempts, 1 s apart, for as long as
  the server stays away. During an outage a request waits for up to that many
  attempts, then gets `503`. Completions emitted while a caller or the listener
  is not connected are not replayed.
- A listener that fails for another reason (`completion listener failed` in the
  log) is not restarted: open `/events` streams end and new ones get `503` until
  `client-agent` is restarted.
- A `POST /tasks` sent while the MCP server is down can leave the agent's own MCP
  connection broken until `client-agent` restarts.
- A protocol error exits the event agent and Compose restarts it
  (`restart: on-failure`).
- The timer fires once per server process.
