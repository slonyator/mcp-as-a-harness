"""Start a tool call as an MCP Task through fastmcp-tasks with full types.

fastmcp-tasks annotates the client of `call_tool_task` as a bare `Client`, whose
transport type basedpyright cannot resolve. This module is the one place that
imports it, and `pyproject.toml` relaxes basedpyright's unknown-type rules for
this package only.
"""

import fastmcp_tasks.client
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_tasks.client import ToolTask
from pydantic import JsonValue


async def call_tool_task[TransportT: ClientTransport](
    client: Client[TransportT], name: str, arguments: dict[str, JsonValue]
) -> ToolTask:
    """Call the tool `name` as an MCP Task and return its handle once accepted."""
    return await fastmcp_tasks.client.call_tool_task(client, name, arguments)
