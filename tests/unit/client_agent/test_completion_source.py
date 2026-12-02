from typing import final, override

import pytest
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp_types import CallToolRequestParams
from pydantic import JsonValue

from mcp_harness.client_agent.completion_source import (
    FETCH_FAILURES,
    McpCompletionSource,
)
from mcp_harness.client_agent.connection import open_events_connection
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import connect


@final
class InvalidResult(Middleware):
    """Answer get_task with content that breaks the tool's schema."""

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name != GET_TASK:
            return await call_next(context)
        content: dict[str, JsonValue] = {"unexpected": True}
        return ToolResult(structured_content=content)


class TestGetTask:
    @pytest.mark.asyncio
    async def test_returns_the_task_as_stored_on_the_server(self) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = task_from_result(
                await worker.call_tool(CREATE_TASK, create_task_arguments("Text."))
            )
            fetched = await McpCompletionSource(events).get_task(created.task_id)

        assert fetched == created

    @pytest.mark.asyncio
    async def test_raises_the_servers_answer_for_an_unknown_task(self) -> None:
        server = create_server()
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            with pytest.raises(ToolError, match="Unknown task_id: nope"):
                _ = await McpCompletionSource(events).get_task("nope")

    @pytest.mark.asyncio
    async def test_raises_a_fetch_failure_for_a_result_that_breaks_the_schema(
        self,
    ) -> None:
        server = create_server()
        server.add_middleware(InvalidResult())
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            with pytest.raises(FETCH_FAILURES):
                _ = await McpCompletionSource(events).get_task("any")
