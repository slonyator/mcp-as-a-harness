# Your harness is an MCP

**Tools for agents, not agents as tools.** I believe this should be the guiding principle for building effective MCP servers.

Lately, I keep hearing the word *harness*. The idea is that prompting alone only gets you so far. You design a workflow, often as a graph, with loops that let the agent check its work and try again. For a coding agent, that might mean running the tests, reading the failures, and revising the code until the tests pass.

So far, so good.

But what if I'm not the one designing those loops and graphs? What if another agent is?

If an agent designs its own workflow, doesn't MCP already give it the interface it needs to discover and use tools? I've been thinking about this topics and exactly at this time, @Philip Schmids blog post [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027) came along. A little later I saw the new skills, tasks and events features that are beta features of the MCP protocol.
