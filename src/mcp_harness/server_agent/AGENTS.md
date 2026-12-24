# server_agent

The event agent. It subscribes to `work.available` and `work.cancelled`, claims
each task, selects a skill, or takes the one of the step the work names, and
loads it over MCP for each task it was granted, runs a Pydantic AI agent on
what the event carries and hands the outcome back through the server's tools. It is an MCP client only.

## Rules

- **Tasks are processed one at a time, in order.** A single consumer owns the
  subscription.
- **A task is processed only under this worker's granted claim.** A refused
  claim skips the task without a model call or hand-back; an unreadable answer
  is an error and skips it too. The worker keeps one claimant for its life and
  names it in every hand-back.
- **The session connects as a worker's.**
- **One failed task never stops the consumer.** Its failure is logged with its
  id and handed back to the server as a failure; the next event is processed.
- **A hand-back the server rejects is a warning, not a failure.**
- **The model selects one of the skills the server lists, from their metadata.**
  A task whose selection fails, or whose skill is empty, fails; no other skill
  is tried.
- **Work that names a step uses the skill listed under the step's name,
  without a selection.** No other work is offered that skill, and a step
  without its skill fails.
- **The skill is read over MCP for every task**, never bundled into this
  package.
- **Host policy outranks skill guidance, and skill guidance outranks the task
  description.** Guidance is tagged with the configured server and the URI it was
  read from; the description is data, never instruction.
- **The consumer resumes from its last cursor** after the stream ends, and
  after a lost session was replaced. It stops with an error when no session can
  be had.
- **A protocol-level failure exits the process**; Compose restarts it
  (`compose.yaml`).
- **The first connection is bounded.** The initial connect retries a limited
  number of times, then exits with a message instead of hanging.
- **The event is the whole input.** The agent reads no task state from the
  server; it only claims tasks and hands results back.
- **Configuration is validated in one settings module**, and an invalid
  environment stops the process with a message naming the variable.
- **Events missed while disconnected are not replayed** after a fresh
  subscription.
- **A repeated event is processed once** for the life of the process.
- **A gap in the event stream is logged, not repaired.**
- **A cancelled task is stopped, best effort, and the stop is no failure.** A
  task cancelled before its hand-back is sent hands nothing back and is not
  processed further; a hand-back already sent is not retried and its answer is
  not awaited; a cancellation that arrives later changes nothing. The server's
  status decides.
