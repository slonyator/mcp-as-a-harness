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
