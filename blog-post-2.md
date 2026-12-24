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

## How the agents work together

You’re probably familiar with the client side of MCP. An agent discovers a tool, calls it, and gets a result. What interested me was the other side of that call. What if the agents doing the work could use the very same MCP server?

That’s how I set up this project. **The agents on both sides are MCP clients.** The client-side agent asks for work to be done. The server-side agents run as separate workers, subscribe to events, and use the server’s tools to send back their results.

```mermaid
flowchart LR
    C("<b>Client-side agent</b><br/>MCP client")
    M("<b>MCP server</b><br/>Tasks · Events · Skills")
    W("<b>Server-side agents</b><br/>MCP clients")

    C -->|Calls a tool| M
    M -->|Returns the result| C
    M -->|Announces work| W
    W -->|Return results| M

    classDef client fill:#EAF1FF,stroke:#6287C7,color:#17386C,stroke-width:1.5px
    classDef server fill:#183350,stroke:#183350,color:#FFFFFF,stroke-width:2px
    classDef worker fill:#E1F6EF,stroke:#419884,color:#125344,stroke-width:1.5px
    class C client
    class M server
    class W worker
    linkStyle default stroke:#73859B,stroke-width:2px
```

### The client-side agent

The client agent sees one tool, `analyze_text`. Its model asks to use it, and the client service checks that the model passed along the original text unchanged. The service handles the rest.

| What the client does | MCP call |
| --- | --- |
| Discover the tools available to this session | `tools/list` |
| Start the analysis as an **MCP Task** | `tools/call` with `analyze_text` |
| Check progress or fetch the result by task ID | `tasks/get` |
| Cancel a running task | `tasks/cancel` |

What I like about this setup is that the same tool also works without the Tasks extension. A client can simply call `analyze_text` and wait for the result.

### The MCP server

The server coordinates the work. It gives the client a task ID and uses **events** to keep both sides informed.

| Event | Who listens | What happens next |
| --- | --- | --- |
| `work.available` | Workers | Each receives the ID and description and can ask to take the job. |
| `work.completed` or `work.failed` | Client service | It fetches the outcome using the task ID. |
| `work.cancelled` | Client service and workers | The client checks the final status. The worker handling the task stops if it can. |

The event tells the client *when to check*. The task holds the result. The client also polls periodically, so it can finish even if it misses an event.

### The server-side agents

If every worker hears about the same job, what keeps them from doing it twice?

Each worker asks the server to reserve the job for it. The server grants only one claim. That’s where the first of the three worker tools comes in.

| Worker tool | What the worker sends | What the server does |
| --- | --- | --- |
| `claim_work` | Task ID and worker ID | Grants one worker the right to process the task. |
| `submit_result` | Both IDs and the result | Makes the result available to the client. |
| `report_failure` | Both IDs and an error message | Records the failure so the client can see what went wrong. |

Only the worker with the claim runs a model. It lists the **skills** on the server, selects one, reads its instructions, and does the work. It then calls either `submit_result` or `report_failure`. The other workers stay available for the next job.

The client never has to choose a worker, and the server never has to call an agent.
