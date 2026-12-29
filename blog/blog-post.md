# MCP is all your harness needs

**Tools for agents, not agents as tools.** I believe this should be the guiding principle for building effective MCP servers.

Lately, I keep hearing the word *harness*. The idea is that prompting alone only gets you so far. A harness gives you the tools to design and run workflows for agents. You can build in loops that let an agent check its work and retry until a goal is met. For a coding agent, that might mean running the tests, reading the failures, and revising the code until the tests pass.\
But why shouldn't one agent design the process for other agents to follow? It could define the steps, how to check the results, and when to try again. The better the harness we use, the better the processes we can design.\
That raises a natural question. If we hand that design work to agents, why not build their harness around MCP, the interface they already use to work with tools?\
First, I came across Philipp Schmid's blog post [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027). Soon after reading it, I watched Jeremiah Lowin and the FastMCP team present three new MCP extensions at their meetup, all in beta. Each could support a different part of the testing loop.

- **Skills** could give the agent access to the project's testing instructions.
- **Tasks** could let it start a long test run and check its progress.
- **Events** could notify it when the run finishes.

Put together, they lead to one idea: you can put an entire agent harness behind an MCP server. The agents only see tools. The workflow, the workers and the skills all live behind it.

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

## One request, from tool call to result

Let’s see how that plays out. I sent one sentence to the requesting agent and asked for a summary: *“MCP lets agents share tools, events and skills.”* To keep the trace short, I ran a single worker.

Here’s what should happen, in order:

1. The requesting agent asks the server which tools it has.
2. It calls `analyze_text` as an **MCP Task**, and the server announces the work.
3. The worker claims the task.
4. The worker picks a **skill** and loads it.
5. The worker does the work and submits the result.
6. The server announces the end, and the requesting agent fetches the result.

The screenshots below are cut from Logfire’s live view of that run, one per step. The coloured label on each row names the service that recorded it: `client-agent` is the requesting agent, `worker-agent-1` is the worker, and `mcp-server` is the server between them. Watch for the `mcp-server` rows. They sit under every call an agent makes.

### 1. The requesting agent discovers the tools

The request starts with `tools/list`. The server logs what it answered in the `tools listed` row. I selected that row on the left, and its details on the right show the arguments of the log: two tools, `analyze_text` and `translate_text`, and nothing else, because this session never declared itself a worker. Then the model decides what to do with the text. It asks for a summary, so `analyze_text` is the one that fits.

![Logfire live view. On the left, the requesting agent sends tools/list and the MCP server logs the tools it listed. On the right, the details of that log show two tools, analyze_text and translate_text.](images/logfire-1-discover.png)

### 2. The tool call becomes a task

The model calls `analyze_text`. The server queues it as a task and logs `task created`. That’s the moment it publishes `work.available`. The call itself returns within milliseconds, while the task keeps running on the server for five seconds.

![The requesting agent calls analyze_text. On the MCP server the call is queued, the task is created, and five seconds later it ends.](images/logfire-2-start-task.png)

### 3. The worker claims the task

The worker receives the **event** and calls `claim_work` with the task ID from the event. The server logs `task claimed`. With two workers, the second one would get a refusal here and move on.

![The worker calls claim_work, the MCP server grants the claim, and the worker logs the work.available event it received.](images/logfire-3-claim.png)

### 4. The worker picks a skill

The worker asks the server for its **skills**. Its agent, `worker-agent-1`, runs a first time to pick one, and the model chooses `task-processing` from the list. The worker then fetches the skill and reads its instructions. Each of those three requests shows up as an `mcp-server` row.

![The worker lists the skills on the MCP server, worker-agent-1 runs and its model selects task-processing, and the worker fetches and reads that skill.](images/logfire-4-skill.png)

### 5. The worker submits the result

With the skill loaded, `worker-agent-1` runs a second time. It’s the same agent as in step 4, now with the skill’s instructions, and its model writes the summary and the keywords. The worker hands them back through `submit_result`, and the server logs `task completed`.

![worker-agent-1 runs again, then the worker calls submit_result and the MCP server marks the task completed.](images/logfire-5-submit.png)

Right after submitting, the worker’s MCP client lists the tools again. Compare the details of its `tools listed` row with the ones from step 1. Same server, same request, but this session declared itself a worker, so it gets five tools instead of two.

![Logfire live view. On the left, the worker’s trace with the tools listed row selected. On the right, the details of that log show five tools: analyze_text, translate_text, claim_work, submit_result and report_failure.](images/logfire-5-worker-tools.png)

### 6. The requesting agent fetches the result

The requesting agent has been waiting on the task ID since step 2. It checked once with `tasks/get` right after the start. Five seconds later the ending event wakes it up, it calls `tasks/get` again and reads the result.

![The requesting agent waits on the task, checks it once with tasks/get, is woken by the ending event and reads the result with a second tasks/get.](images/logfire-6-result.png)

The two agents never appear in the same call. Every row that crosses a service boundary goes through `mcp-server`.

### A second run: two workers, one after the other

So far one call meant one piece of work for one worker. It doesn’t have to. The server has a second tool, `translate_text`, which you already saw in the tool lists above. For this run I started both workers, `worker-agent-1` and `worker-agent-2`. I sent: *“Translate into German: MCP lets agents share tools, events and skills.”*

Behind that one tool the server runs two steps. One worker translates. When it has handed its translation back, a different worker proofreads it. Only then does the call return.

The requesting agent knows none of this. It calls one tool, gets one task ID and waits for one result. How many workers there are, and in which order they run, is the server’s business.

#### One call, two pieces of work

The server lists the same two tools to the requesting agent, and this time its model picks `translate_text`. As before, the call becomes a task. Look at the three `mcp-server` rows at the bottom. The task is announced at 22:41:44. Two seconds later, the server announces a second piece of work under the same ID with `:proofreading` appended. The task ends another two seconds after that.

![The requesting agent is listed two tools and calls translate_text. On the MCP server the task is created, two seconds later a second piece of work is created under the same ID with the suffix proofreading, and two seconds after that the task ends.](images/logfire-7-one-call.png)

#### The first worker translates

Both workers receive the event, and `worker-agent-1` wins the claim. The event names the step, so there’s nothing for the model to choose: the worker loads the skill called `translation` straight away. That’s why its agent runs only once here, not twice as in the first run. Its model translates, and the worker hands the draft back with `submit_result`. The task isn’t finished at this point. The server only logs that this step is completed.

![worker-agent-1 claims the work, lists the skills, fetches and reads the translation skill, runs its model and calls submit_result. The MCP server logs the step as completed.](images/logfire-8-translation.png)

#### The translator isn’t allowed to proofread

Now the server publishes the second event, and again both workers try to claim it. This is the claim of `worker-agent-1`, which just translated. The server refuses it, and the details on the right say why: the claimant is `worker-agent-1`, and the outcome is `excluded`. The server remembers who handed back the translation and keeps that worker out of the next step. The worker logs `task skipped` and moves on.

![Logfire live view. On the left, worker-agent-1 calls claim_work for the proofreading and the MCP server logs task claim refused. On the right, the details of that log show the claimant worker-agent-1 and the outcome excluded.](images/logfire-9-excluded.png)

#### The second worker proofreads

`worker-agent-2` gets the claim. Its event carries the draft along with the original text, and it loads the `proofreading` skill. The rest looks the same as for the first worker, down to `submit_result`. The two workers never talked to each other. The draft travelled from one to the other through the server.

![worker-agent-2 claims the proofreading, fetches and reads the proofreading skill, runs its model and calls submit_result. The MCP server logs the proofreading as completed.](images/logfire-10-proofreading.png)

#### The requesting agent gets one result

On the requesting agent’s side, nothing is different from the first run. It checks the task once at 22:41:44, is woken once at 22:41:48 and reads the result: *“MCP ermöglicht es Agenten, Tools, Ereignisse und Fähigkeiten zu teilen.”* It waited four seconds, and it never learned that two workers were involved.

![The requesting agent waits on the task, checks it once with tasks/get, is woken four seconds later and reads the result with a second tasks/get.](images/logfire-11-result.png)

### Who did the work

Logfire also has a page that lists the agents it found in the traces. For the minute that holds both runs, it shows three: the requesting agent and the two workers.

![Logfire’s Agents page for both runs. Three cards: worker-agent-1 with 3 runs, client-agent with 2 runs and worker-agent-2 with 1 run, all on Pydantic AI.](images/logfire-12-agents.png)

The run counts match what the traces showed. `client-agent` ran twice, once per request. `worker-agent-1` ran three times: twice in the first run, to pick the skill and to do the work, and once in the second run, to translate. `worker-agent-2` ran once, to proofread. There’s no fourth card for the server. It runs no model. It only passes work between the three.

The pipeline changed from one worker to two in sequence, and the client’s side of the protocol stayed the same.

## Improving the process behind the scenes

That’s the point of putting the harness behind an MCP server. One worker or two in a row: it all depends on the harness and its skills, and both sit behind the server.

This makes it easy to improve a process without touching the client. You can update a skill, add more workers, or change the scripts behind a tool. All of that runs behind the server, and the client never sees it. It calls the same tool, and still, the work gets done.

The code, the skills and everything else from this post are in the GitHub repo: [slonyator/mcp-as-a-harness](https://github.com/slonyator/mcp-as-a-harness).

## References

### Blog post

- Philipp Schmid, [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027): the idea this demo follows, a harness that coordinates longer work over MCP.

### Talks

From the FastMCP Meetup at GitHub, 2026-12-02.

- Jeremiah Lowin, [Skills over MCP](https://youtu.be/S7kWKF5f5o8): skills that ship, update and are distributed beside the server's tools.
- Sydney Runkle, [MCP Tasks](https://youtu.be/RoJ2ZgM8eys): asynchronous tool execution, the task lifecycle and completion notifications.
- Nate Nowack, [MCP Events](https://youtu.be/W15vLDIDfkA): typed events, delivery modes and cursor-based recovery.
- Pamela Fox, [MCP Apps](https://youtu.be/inaQ6_VU6rc) ([slides](https://pamelafox.github.io/my-py-talks/mcp-images-apps/)): MCP Apps and multimodal results, neither of which the demo uses.

### Documentation

- [FastMCP Tasks](https://gofastmcp.com/docs/servers/tasks): running a tool as an MCP Task.
- [FastMCP Events](https://gofastmcp.com/docs/servers/events): declaring and delivering events.
- [FastMCP Skills](https://gofastmcp.com/docs/servers/skills): serving skills.
- [PydanticAI](https://ai.pydantic.dev/): the framework of both agents.
- [PydanticAI MCP client](https://pydantic.dev/docs/ai/mcp/client/): giving an agent an MCP server's tools.

### SEPs

| SEP | Extension | SEP status | Extension stage | SDK status |
|---|---|---|---|---|
| [SEP-2663](https://modelcontextprotocol.io/seps/2663-tasks-extension) | Tasks, `io.modelcontextprotocol/tasks` | Final | Beta, to Core | `fastmcp-tasks` calls it experimental |
| [SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension) | Events, `io.modelcontextprotocol/events` | Final | Beta | `fastmcp-events` calls itself experimental |
| [SEP-2640](https://modelcontextprotocol.io/seps/2640-skills-extension) | Skills, `io.modelcontextprotocol/skills` | Final | Beta | part of `fastmcp` |

The statuses are as of 2026-12-17. A SEP's status says that its text is agreed. The extension stage and the SDK's own label say how far the extension and its implementation may still change.

The [Tasks specification](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks) defines the task lifecycle and requires authorization on every task request, which this demo does not implement.

### Further reading

- Philipp Schmid, [What are agent swarms](https://www.philschmid.de/what-are-agent-swarms): the case for verification and shared findings.
- Jeremiah Lowin, [FastMCP 4.2](https://jlowin.dev/blog/fastmcp-4-2): the release post that goes with the skills talk.
- LangChain, [Agents Are Going Async](https://www.langchain.com/blog/agents-are-going-async): returning results to an active orchestrator.
