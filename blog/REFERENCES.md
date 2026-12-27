# References

## Blog post

- Philipp Schmid, [Why I'm Bullish on MCP for 2027](https://www.philschmid.de/mcp-2027):
  the idea the demo follows, a harness that coordinates longer work over MCP.

## Talks

From the FastMCP Meetup at GitHub, 2026-12-02.

- Jeremiah Lowin, [Skills over MCP](https://youtu.be/S7kWKF5f5o8): skills that
  ship, update and are distributed beside the server's tools.
- Sydney Runkle, [MCP Tasks](https://youtu.be/RoJ2ZgM8eys): asynchronous tool
  execution, the task lifecycle and completion notifications.
- Nate Nowack, [MCP Events](https://youtu.be/W15vLDIDfkA): typed events,
  delivery modes and cursor-based recovery.
- Pamela Fox, [MCP Apps](https://youtu.be/inaQ6_VU6rc)
  ([slides](https://pamelafox.github.io/my-py-talks/mcp-images-apps/)): MCP Apps
  and multimodal results, both non-goals here.

## Documentation

- [FastMCP Tasks](https://gofastmcp.com/docs/servers/tasks): running a tool as
  an MCP Task.
- [FastMCP Events](https://gofastmcp.com/docs/servers/events): declaring and
  delivering events.
- [FastMCP Skills](https://gofastmcp.com/docs/servers/skills): serving skills.
- [PydanticAI](https://ai.pydantic.dev/): the framework of both agents.
- [PydanticAI MCP client](https://pydantic.dev/docs/ai/mcp/client/): giving an
  agent an MCP server's tools.

## SEPs

| SEP | Extension | SEP status | Extension stage | SDK status |
|---|---|---|---|---|
| [SEP-2663](https://modelcontextprotocol.io/seps/2663-tasks-extension) | Tasks, `io.modelcontextprotocol/tasks` | Final | Beta, to Core | `fastmcp-tasks` calls it experimental |
| [SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension) | Events, `io.modelcontextprotocol/events` | Final | Beta | `fastmcp-events` calls itself experimental |
| [SEP-2640](https://modelcontextprotocol.io/seps/2640-skills-extension) | Skills, `io.modelcontextprotocol/skills` | Final | Beta | part of `fastmcp` |

The statuses are as of 2026-12-17. A SEP's status says that its text is agreed;
the extension stage and the SDK's own label say how far the extension and its
implementation may still change.

The [Tasks specification](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks)
defines the task lifecycle and requires authorization on every task request,
which this demo does not implement.

## Further reading

- Philipp Schmid, [What are agent swarms](https://www.philschmid.de/what-are-agent-swarms):
  the case for verification and shared findings.
- Jeremiah Lowin, [FastMCP 4.2](https://jlowin.dev/blog/fastmcp-4-2): the
  release post that goes with the skills talk.
- LangChain, [Agents Are Going Async](https://www.langchain.com/blog/agents-are-going-async):
  returning results to an active orchestrator.
