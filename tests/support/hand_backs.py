"""MCP servers whose hand-back calls fail.

`faulty_app` serves a server whose first hand-back response is lost by a
`Fault`. `HAND_BACK_TOOLS` names the tools whose calls a `Rejecting` middleware
can answer with a protocol error instead of applying them. A `HandBackRecorder`
records which Task each hand-back call names and can hold the next one.
"""

import asyncio
from typing import Final, final, override

from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp_types import CallToolRequestParams
from pydantic import BaseModel

from mcp_harness.contract import REPORT_FAILURE, SUBMIT_RESULT
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.support.unreachable import Fault, ToolFault

HAND_BACK_TOOLS: Final = frozenset({SUBMIT_RESULT, REPORT_FAILURE})


def faulty_app(fault: Fault) -> ToolFault:
    """A fresh MCP server whose first hand-back response is lost by `fault`."""
    return ToolFault(Instance.create().http_app(path="/mcp"), fault, HAND_BACK_TOOLS)


class _NamedTask(BaseModel):
    task_id: str


class _Arguments(BaseModel):
    arguments: _NamedTask


@final
class HandBackRecorder(Middleware):
    """Record each hand-back call at entry as `(tool, task_id)`, and hold the next.

    `hold` makes the next hand-back call wait after it is recorded; `held` is set
    when one waits and `release` lets it go.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.held = asyncio.Event()
        self._holding = False
        self._gate = asyncio.Event()

    def hold(self) -> None:
        """Hold the next hand-back call."""
        self._holding = True
        self._gate.clear()
        self.held.clear()

    def release(self) -> None:
        """Let the held hand-back call go."""
        self._holding = False
        self._gate.set()

    def for_task(self, task_id: str) -> list[str]:
        """The tools of the hand-back calls that named `task_id`, in order."""
        return [tool for tool, named in self.calls if named == task_id]

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name in HAND_BACK_TOOLS:
            raw = context.message.model_dump_json(include={"arguments"})
            named = _Arguments.model_validate_json(raw).arguments
            self.calls.append((context.message.name, named.task_id))
            if self._holding:
                self._holding = False
                self.held.set()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await self._gate.wait()
        return await call_next(context)
