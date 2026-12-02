import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager
from typing import final, override

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventsExtension
from mcp_types import CallToolRequestParams
from pydantic import BaseModel, JsonValue

from mcp_harness.client_agent.completion_source import (
    FETCH_FAILURES,
    McpCompletionSource,
    Subscription,
)
from mcp_harness.client_agent.connection import (
    RETRY_INTERVAL_SECONDS,
    open_events_connection,
)
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.support.client_agent import create_and_complete


class Malformed(BaseModel):
    other: int


def disconnected() -> bool:
    return False


async def take_through(subscription: Subscription, task_id: str) -> list[str]:
    received: list[str] = []
    with tolerate_unclosed_push_stream():
        async with aclosing(aiter(subscription)) as task_ids:
            async with asyncio.timeout(EVENT_TIMEOUT):
                while task_id not in received:
                    received.append(await anext(task_ids))
    return received


async def drain(subscription: Subscription) -> list[str]:
    with tolerate_unclosed_push_stream():
        async with (
            asyncio.timeout(EVENT_TIMEOUT),
            aclosing(aiter(subscription)) as task_ids,
        ):
            return [task_id async for task_id in task_ids]


def malformed_server() -> tuple[FastMCP[None], EventsExtension]:
    server: FastMCP[None] = FastMCP("malformed")
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(TASK_COMPLETED)(Malformed)
    return (server, events)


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


class TestSubscribeFromNow:
    @pytest.mark.asyncio
    async def test_delivers_only_completions_after_the_call(self) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            _ = await create_and_complete(worker, "Before.")
            subscription = await McpCompletionSource(events).subscribe_from_now()
            after = await create_and_complete(worker, "After.")

            assert await take_through(subscription, after.task_id) == [after.task_id]

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_server_is_there(
        self,
    ) -> None:
        server, emitter = malformed_server()
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            subscription = await McpCompletionSource(events).subscribe_from_now()
            await emitter.emit(Malformed(other=1), event_id="x")

            with pytest.raises(ValueError, match="task_id"):
                _ = await drain(subscription)

    @pytest.mark.asyncio
    async def test_ends_quietly_and_reports_a_lost_server_when_its_stream_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server, emitter = malformed_server()
        clients: list[InMemoryClient] = []

        @asynccontextmanager
        async def connector() -> AsyncGenerator[InMemoryClient]:
            async with connect(server) as client:
                clients.append(client)
                yield client

        async with open_events_connection(connector, attempts=1) as events:
            subscription = await McpCompletionSource(events).subscribe_from_now()
            connected = subscription.lost
            monkeypatch.setattr(clients[0], "is_connected", disconnected)
            await emitter.emit(Malformed(other=1), event_id="x")

            received = await drain(subscription)

        assert (connected, received, subscription.lost) == (False, [], True)

    @pytest.mark.asyncio
    async def test_ends_and_reports_a_lost_server_when_the_server_goes_away(
        self,
    ) -> None:
        server = create_server()
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            subscription = await McpCompletionSource(events).subscribe_from_now()
            with tolerate_unclosed_push_stream():
                draining = asyncio.create_task(drain(subscription))
                await asyncio.sleep(0)
                await events.aclose()
                received = await draining

        assert (received, subscription.lost) == ([], True)


class TestResume:
    @pytest.mark.asyncio
    async def test_continues_after_the_cursor(self) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            source = McpCompletionSource(events)
            subscription = await source.subscribe_from_now()
            first = await create_and_complete(worker, "First.")
            _ = await take_through(subscription, first.task_id)
            second = await create_and_complete(worker, "Second.")
            resumed = await source.resume(subscription.cursor)
            received = await take_through(resumed, second.task_id)

        assert received[-1] == second.task_id

    @pytest.mark.asyncio
    async def test_tries_again_after_the_retry_interval_while_the_server_is_away(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server = create_server()
        clients: list[InMemoryClient] = []
        sleeps: list[float] = []
        calls: list[int] = []

        @asynccontextmanager
        async def connector() -> AsyncGenerator[InMemoryClient]:
            calls.append(len(calls) + 1)
            if len(calls) == 2:
                msg = "Client failed to connect: All connection attempts failed"
                raise RuntimeError(msg)
            async with connect(server) as client:
                clients.append(client)
                yield client

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with open_events_connection(connector, attempts=1) as events:
            monkeypatch.setattr(clients[0], "is_connected", disconnected)

            resumed = await McpCompletionSource(events, sleep=sleep).resume(None)
            lost = resumed.lost

        assert (sleeps, lost) == ([RETRY_INTERVAL_SECONDS], False)
