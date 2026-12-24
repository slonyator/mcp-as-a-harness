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

The server exposes three additional tools to workers. They use the same task ID throughout.

| Worker tool | What the worker sends | What the server does |
| --- | --- | --- |
| `claim_work` | Task ID and worker ID | Grants one worker the right to process the task. |
| `submit_result` | Both IDs and the result | Makes the result available to the requesting agent. |
| `report_failure` | Both IDs and an error message | Records the failure so the requesting agent can see what went wrong. |

The requesting agent never has to choose a worker, and the server never has to call an agent. Let’s follow a request through Logfire to see how that plays out.
