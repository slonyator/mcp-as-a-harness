"""PydanticAI client agent that turns user input into create_task calls."""

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai import Agent, RunContext
from pydantic_ai.mcp import MCPToolset
from pydantic_ai.tools import ToolDefinition

from mcp_harness.contract import CREATE_TASK

INSTRUCTIONS = (
    "You are the client of a task harness. For every user message, call the "
    f"{CREATE_TASK} tool exactly once with the full message text as the "
    "description, then reply with one short line confirming the task ID."
)


def _only_create_task(_ctx: RunContext[None], tool: ToolDefinition) -> bool:
    return tool.name == CREATE_TASK


def create_agent[TransportT: ClientTransport](
    client: Client[TransportT], model: str
) -> Agent[None, str]:
    """Build the client agent with an MCP toolset restricted to create_task."""
    toolset: MCPToolset[None] = MCPToolset(client)
    return Agent(
        model,
        deps_type=type(None),
        instructions=INSTRUCTIONS,
        toolsets=[toolset.filtered(_only_create_task)],
    )


async def handle_input(agent: Agent[None, str], text: str) -> str:
    """Run the agent for one line of user input and return its reply."""
    result = await agent.run(text)
    return result.output
