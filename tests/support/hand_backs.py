"""MCP servers whose hand-back calls fail.

`faulty_app` serves a server whose first hand-back response is lost by a
`Fault`. `InvalidHandBacks` answers every hand-back with a protocol error
instead of applying it.
"""

from typing import Final, final, override

from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from mcp_types import CallToolRequestParams

from mcp_harness.contract import COMPLETE_TASK, FAIL_TASK
from mcp_harness.mcp_server import create_server
from tests.support.unreachable import Fault, ToolFault

HAND_BACK_TOOLS: Final = frozenset({COMPLETE_TASK, FAIL_TASK})


@final
class InvalidHandBacks(Middleware):
    """Answer every hand-back call with a `-32602` protocol error."""

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name in HAND_BACK_TOOLS:
            raise MCPError(INVALID_PARAMS, "invalid for test")
        return await call_next(context)


def faulty_app(fault: Fault) -> ToolFault:
    """A fresh MCP server whose first hand-back response is lost by `fault`."""
    return ToolFault(create_server().http_app(path="/mcp"), fault, HAND_BACK_TOOLS)
