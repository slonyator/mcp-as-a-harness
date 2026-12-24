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

All three agents connect to the same MCP server. When the client agent calls `tools/list`, it sees just one tool, `analyze_text`. The two event agents connect as workers, so they see three more — `claim_work`, `submit_result`, and `report_failure`.

```mermaid
flowchart LR
    C("<b>Client agent</b><br/>Discovers tools<br/>Requests work")
    subgraph M["MCP server"]
        T("<b>MCP Task</b><br/>ID · Status · Result")
    end
    A("<b>Event agent 1</b><br/>Selects a skill<br/>Does the work")
    B("<b>Event agent 2</b><br/>Skips this task")

    C -->|analyze_text| T
    T -->|ID, then result| C
    T -->|work.available| A
    A -->|Claims and completes| T
    T -->|work.available| B

    classDef client fill:#EAF1FF,stroke:#6287C7,color:#17386C,stroke-width:1.5px
    classDef server fill:#183350,stroke:#183350,color:#FFFFFF,stroke-width:2px
    classDef worker fill:#E1F6EF,stroke:#419884,color:#125344,stroke-width:1.5px
    class C client
    style M fill:#F1F5F9,stroke:#A2B4C8,color:#183350
    class T server
    class A,B worker
    linkStyle default stroke:#73859B,stroke-width:2px
```

When a request comes in, the model asks to call `analyze_text`. The client service checks that the model passed along the original text unchanged, then sends the request through `tools/call` as an **MCP Task**. The server returns a task ID so the client can track the work.

Both event agents receive the same **`work.available` event** and call `claim_work`. The server grants only one claim. Here, agent 1 gets it, chooses a **skill** from the server, and follows its instructions. It calls `submit_result` on success or `report_failure` if something goes wrong.

When the client service receives `work.completed`, `work.failed`, or `work.cancelled`, it checks the task's status with `tasks/get`. It also polls in case it misses an event. On success, it streams the result over HTTP as `task.completed` on `/events`.

What I like about this setup is that **the same tool works with or without MCP Tasks**. A client without the Tasks extension can call `analyze_text` and wait for the result. Either way, the client never has to know which agent does the work.
