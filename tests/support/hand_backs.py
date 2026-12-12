"""MCP servers whose hand-back calls fail.

`faulty_app` serves a server whose first hand-back response is lost by a
`Fault`. `HAND_BACK_TOOLS` names the tools whose calls a `Rejecting` middleware
can answer with a protocol error instead of applying them.
"""

from typing import Final

from mcp_harness.contract import COMPLETE_TASK, FAIL_TASK
from mcp_harness.mcp_server import create_server
from tests.support.unreachable import Fault, ToolFault

HAND_BACK_TOOLS: Final = frozenset({COMPLETE_TASK, FAIL_TASK})


def faulty_app(fault: Fault) -> ToolFault:
    """A fresh MCP server whose first hand-back response is lost by `fault`."""
    return ToolFault(create_server().http_app(path="/mcp"), fault, HAND_BACK_TOOLS)
