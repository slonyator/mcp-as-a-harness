# MCP Harness

A minimal demo of MCP-native agent collaboration: the MCP server exposes tools,
events and a skill to agents, rather than exposing agents as tools. It follows
Philipp Schmid's [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027).

## Architecture

```mermaid
flowchart TD
    U[User] --> C[Client Agent — PydanticAI]
    C -->|Tool calls and skill discovery| M[MCP Server — FastMCP]
    M -->|task.completed| C
    M -->|task.created| S[Server / Event Agent — PydanticAI]
    S -->|Tool calls and skill discovery| M
    T[Internal timer] -->|Creates task| M
```

- **`client-agent`:** interactive CLI. A PydanticAI agent, limited to
  `create_task`, turns each non-blank input line into a task. A background
  subscription to `task.completed` displays every result.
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
| `get_task` | `task_id` | Returns the task; unknown ID is a `ToolError`. |
| `complete_task` | `task_id`, `result` | First result wins and emits `task.completed` once. |

- Events `task.created` and `task.completed` carry `task_id` only.
- Skill `task-processing` at `skill://task-processing/SKILL.md`: a one-sentence
  summary and exactly three keywords.
- State is an in-memory dictionary. Nothing is persisted.
- The Events extension is experimental (`fastmcp-events 4.2.6`, SEP-3415), with
  push delivery over Streamable HTTP at `:8000/mcp`.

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

Opt-in and paid: builds the Compose stack in a throwaway project, types a
sentence into the real client CLI and checks the stored task, the summary, the
three keywords and the timer task, using the real model. It needs Docker and a
`.env` with a real provider key. `make check` never runs it.

## Configuration

Copy `.env.example` to `.env` (git-ignored). Never commit keys.

| Variable | Meaning |
|---|---|
| `MCP_HARNESS_MODEL` | PydanticAI model string, such as `openai:<model>` or `anthropic:<model>`. `test` runs offline with placeholder output. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Key for the chosen provider. |
| `LOGFIRE_TOKEN` | Optional. Sends traces to Logfire when set. |
| `MCP_HARNESS_CONNECT_ATTEMPTS` | Initial connection attempts, 1 s apart. Default 20. Leave unset rather than empty. |
| `MCP_HARNESS_AUTONOMOUS_DELAY_SECONDS` | Timer delay. Default 30. |
| `MCP_HARNESS_MCP_URL` | Set by Compose to `http://mcp-server:8000/mcp`. |
| `MCP_HARNESS_HOST` | Set by Compose to `0.0.0.0` for `mcp-server`. |

## Run and verify

```sh
cp .env.example .env
# Set MCP_HARNESS_MODEL and the matching provider key in .env
docker compose up --build -d
docker compose attach client-agent   # detach with Ctrl-P Ctrl-Q
# In another terminal:
docker compose logs -f mcp-server server-agent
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
2. **Client scenario.** Attach, type a sentence and press Enter. The client
   prints a reply, then `task <id> completed`, `summary: ...` and
   `keywords: a, b, c`. Find the ID and the ordered log lines:

   ```sh
   ID=$(docker compose logs --no-color mcp-server | grep -o 'task created [0-9a-f]\{32\} source=client' | tail -1 | cut -d' ' -f3)
   docker compose logs --no-color -t | sort -k3,3 | grep -E "task created $ID source=client|event received task.created $ID|skill loaded skill://task-processing/SKILL.md for $ID|agent run $ID|task completed $ID|task result $ID"
   ```

   Expected, in order: `task created <id> source=client`,
   `event received task.created <id>`,
   `skill loaded skill://task-processing/SKILL.md for <id>`, `agent run <id>`,
   `task completed <id>`, `task result <id>`. The timer task also appears in the
   attached client about 30 s after `up`; filter by `$ID`.
3. **Autonomous scenario.** After the stop and restart above, wait about 40 s:

   ```sh
   T0=$(date -u +%FT%TZ)   # take this before the restart
   docker compose logs --no-color -t --since "$T0" mcp-server server-agent | sort -k3,3 | grep -E "subscribed to task.created|task created [0-9a-f]{32} source=timer|event received|skill loaded|agent run [0-9a-f]|task completed"
   ```

   `subscribed to task.created` comes before `task created <id> source=timer`,
   followed by the same five-line sequence through `task completed <id>`, with no
   user input.

Verification notes: with `MCP_HARNESS_MODEL=test` the display shows
`summary: a` and `keywords: a, a, a`. Real summaries and keywords need a
provider key (R1/R2 not verified: no provider key).

## Known limitations

- A `task.created` emitted while the event agent is disconnected is not replayed
  after a fresh subscription. Within one process the agent resumes from its last
  cursor.
- State is lost on restart.
- A protocol error exits the event agent and Compose restarts it
  (`restart: on-failure`).
- The timer fires once per server process.
