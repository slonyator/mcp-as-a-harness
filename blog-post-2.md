# Your harness is an MCP

**Tools for agents, not agents as tools.** I believe this should be the guiding principle for building effective MCP servers.

Lately, I keep hearing the word *harness*. The idea is that prompting alone only gets you so far. A harness gives you the tools to design and run workflows for agents. You can build in loops that let an agent check its work and retry until a goal is met. For a coding agent, that might mean running the tests, reading the failures, and revising the code until the tests pass.\
But why shouldn't one agent design the process for other agents to follow? It could define the steps, how to check the results, and when to try again. The better the harness we use, the better the processes we can design.\
That raises a natural question. If we hand that design work to agents, why not build their harness around MCP, the interface they already use to work with tools?\
First, I came across Philipp Schmid's blog post [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027). Soon after reading it, I discovered three MCP extensions in beta. Each could support a different part of the testing loop.

- **Skills** could give the agent access to the project's testing instructions.
- **Tasks** could let it start a long test run and check its progress.
- **Events** could notify it when the run finishes.

So I decided to give it a try. I built a small project to see how much of an agent harness could live inside an MCP server. In it, multiple agents work together without ever calling each other directly.

## How an MCP tool call puts another agent to work

We usually think of agents as consumers of MCP tools. But what if other agents did the work behind a tool call?

In this project, agents sit on both sides of the workflow. The **requesting agent** calls a tool. The **worker agents** listen for work and use the same server’s tools to send back results. From the protocol’s perspective, **they’re all MCP clients.**

Being the same kind of client doesn’t mean seeing the same tools. An MCP server can expose a different set of tools to each session. Here, a worker declares its role when it connects, and only then does the server list the tools for handing work back. The requesting agent never sees them.

I built the harness so that skill selection happens in the background. The requesting agent doesn’t even need to know which skills are available. MCP leaves that choice to the application.

![The requesting agent calls a tool on the MCP server. Worker agents receive an event and return the result through that same server.](mcp-agent-roles.svg)

### The requesting agent

Here’s how the requesting agent uses MCP to discover tools and manage tasks.

| What the requesting agent does | MCP call |
| --- | --- |
| Discover the tools available to this session | `tools/list` |
| Start the analysis as an **MCP Task** | `tools/call` with `analyze_text` |
| Check progress or fetch the result by task ID | `tasks/get` |
| Cancel a running task | `tasks/cancel` |

What I like about this setup is that the same tool also works without the Tasks extension. A client can simply call `analyze_text` and wait for the result.

### The MCP server

When the requesting agent calls `analyze_text` as an **MCP Task**, the server gives it an ID to track the work. How does a worker find out there’s something to do?

That’s where **Events** come in. The server announces the work to subscribed workers and waits for a result. The same MCP server also hosts the **skills** the workers use.

| Event | Who listens | What happens next |
| --- | --- | --- |
| `work.available` | Workers | Each receives the ID and description and can ask to take the job. |
| `work.completed` or `work.failed` | Requesting agent | It fetches the outcome using the task ID. |
| `work.cancelled` | Requesting agent and workers | The requesting agent checks the final status. The worker handling the task stops if it can. |

The requesting agent uses the original ID to fetch the task’s status and result with `tasks/get`. It checks when an event arrives and polls periodically in case it misses one.

### The worker agents

Each worker subscribes to `work.available` **event**. The event carries the task ID and description, so the worker can call `claim_work` right away. It never needs to look up the **task** with `tasks/get`.

Once a worker claims a task, it asks the MCP server which **skills** are available, picks one based on the task description, and loads it on the fly.

This is where the per-session tool list from the beginning comes in. Because the worker declared its role, the server exposes three additional tools to it, and refuses them to any other session. They use the same task ID throughout.

| Worker tool | What the worker sends | What the server does |
| --- | --- | --- |
| `claim_work` | Task ID and worker ID | Grants one worker the right to process the task. |
| `submit_result` | Both IDs and the result | Makes the result available to the requesting agent. |
| `report_failure` | Both IDs and an error message | Records the failure so the requesting agent can see what went wrong. |

The requesting agent never has to choose a worker, and the server never has to call an agent.

## Following one request through Logfire

Let’s see how that plays out. I sent one sentence to the requesting agent and asked for a summary: *“MCP lets agents share tools, events and skills.”* To keep the trace short, I ran a single worker.

Here’s what should happen, in order:

1. The requesting agent asks the server which tools it has.
2. It calls `analyze_text` as an **MCP Task**, and the server announces the work.
3. The worker claims the task.
4. The worker picks a **skill** and loads it.
5. The worker does the work and submits the result.
6. The server announces the end, and the requesting agent fetches the result.

The screenshots below are cut from Logfire’s live view of that run, one per step. The coloured label on each row names the service that recorded it: `client-agent` is the requesting agent, `server-agent` is the worker, and `mcp-server` is the server between them. Watch for the `mcp-server` rows. They sit under every call an agent makes.

### 1. The requesting agent discovers the tools

The request starts with `tools/list`. The server logs what it answered in the `tools listed` row. I selected that row on the left, and its details on the right show the arguments of the log: one tool, `analyze_text`, and nothing else, because this session never declared itself a worker. Then the model decides what to do with the text.

![Logfire live view. On the left, the requesting agent sends tools/list and the MCP server logs the tools it listed. On the right, the details of that log show a single tool, analyze_text.](logfire-1-discover.png)

### 2. The tool call becomes a task

The model calls `analyze_text`. The server queues it as a task and logs `task created`. That’s the moment it publishes `work.available`. The call itself returns within milliseconds, while the task keeps running on the server for about five seconds.

![The requesting agent calls analyze_text. On the MCP server the call is queued, the task is created, and five seconds later it ends.](logfire-2-start-task.png)

### 3. The worker claims the task

The worker receives the **event** and calls `claim_work` with the task ID from the event. The server logs `task claimed`. With two workers, the second one would get a refusal here and move on.

![The worker calls claim_work, the MCP server grants the claim, and the worker logs the work.available event it received.](logfire-3-claim.png)

### 4. The worker picks a skill

The worker asks the server for its **skills**, and its model picks `task-processing` from the list. It then fetches the skill and reads its instructions. Each of those three requests shows up as an `mcp-server` row.

![The worker lists the skills on the MCP server, its model selects task-processing, and the worker fetches and reads that skill.](logfire-4-skill.png)

### 5. The worker submits the result

With the skill loaded, the worker’s model writes the summary and the keywords. The worker hands them back through `submit_result`, and the server logs `task completed`.

![The worker’s model runs, then the worker calls submit_result and the MCP server marks the task completed.](logfire-5-submit.png)

Right after submitting, the worker’s MCP client lists the tools again. Compare the details of its `tools listed` row with the ones from step 1. Same server, same request, but this session declared itself a worker, so it gets four tools instead of one.

![Logfire live view. On the left, the worker’s trace with the tools listed row selected. On the right, the details of that log show four tools: analyze_text, claim_work, submit_result and report_failure.](logfire-5-worker-tools.png)

### 6. The requesting agent fetches the result

The requesting agent has been waiting on the task ID since step 2. It checked once with `tasks/get` right after the start. Five seconds later the ending event wakes it up, it calls `tasks/get` again and reads the result.

![The requesting agent waits on the task, checks it once with tasks/get, is woken by the ending event and reads the result with a second tasks/get.](logfire-6-result.png)

The two agents never appear in the same call. Every row that crosses a service boundary goes through `mcp-server`.
