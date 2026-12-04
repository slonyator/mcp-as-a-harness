# server_agent

The event agent. It subscribes to `task.created`, loads the `task-processing`
skill over MCP for each task, runs a Pydantic AI agent with it and completes the
task through the server's tool. It is an MCP client only.

## Rules

- **Tasks are processed one at a time, in order.** A single consumer owns the
  subscription.
- **One failed task never stops the consumer.** A task's failure is logged with
  its id and the task stays pending; the next event is processed.
- **An already completed task is skipped**, so a redelivered event completes
  nothing twice.
- **The skill is read over MCP for every task**, never bundled into this
  package. The agent's instructions are the skill's text.
- **The consumer resumes from its last cursor** after the stream ends, and
  after a lost session was replaced. It stops with an error when no session can
  be had.
- **A protocol-level failure exits the process**; Compose restarts it
  (`compose.yaml`).
- **The first connection is bounded.** The initial connect retries a limited
  number of times, then exits with a message instead of hanging.
- **Events carry the task id only.** The task is fetched through the tools.
- **Configuration is validated in one settings module**, and an invalid
  environment stops the process with a message naming the variable.
- **Events missed while disconnected are not replayed** after a fresh
  subscription.
