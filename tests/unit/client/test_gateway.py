import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager
from typing import final, override

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventsExtension, models
from mcp_types import CallToolRequestParams
from pydantic import BaseModel, JsonValue

from mcp_harness.client.events import (
    RETRY_INTERVAL_SECONDS,
    Connection,
    ServerLostError,
)
from mcp_harness.client.gateway import (
    NotFoundError,
    Subscription,
    TaskServer,
    UnreadableError,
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
from tests.support.client import create_and_complete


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
class Outage:
    """A server that refuses connections until `away_for` pauses have passed.

    The pause that ends the outage also completes a task, so that task
    completes while the server is away.
    """

    def __init__(
        self, server: FastMCP[None], worker: InMemoryClient, *, away_for: int
    ) -> None:
        self.server = server
        self.worker = worker
        self.away_for = away_for
        self.down = False
        self.sleeps: list[float] = []
        self.missed: str | None = None

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[InMemoryClient]:
        if self.down:
            msg = "Client failed to connect: All connection attempts failed"
            raise RuntimeError(msg)
        async with connect(self.server) as client:
            yield client

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if len(self.sleeps) == self.away_for:
            missed = await create_and_complete(self.worker, "Missed.")
            self.missed = missed.task_id
            self.down = False


async def follow_through_outage(away_for: int) -> tuple[list[str], Outage]:
    server = create_server()
    async with connect(server) as worker:
        outage = Outage(server, worker, away_for=away_for)
        async with Connection(outage.connect, attempts=1) as events:
            following = await TaskServer(events, sleep=outage.sleep).follow()
            _ = await create_and_complete(worker, "First.")
            received: list[str] = []
            with tolerate_unclosed_push_stream():
                async with (
                    aclosing(aiter(following)) as task_ids,
                    asyncio.timeout(EVENT_TIMEOUT),
                ):
                    received.append(await anext(task_ids))
                    outage.down = True
                    await events.aclose()
                    while outage.missed is None or received[-1] != outage.missed:
                        received.append(await anext(task_ids))
    return (received, outage)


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


class TestGet:
    @pytest.mark.asyncio
    async def test_returns_the_task_as_stored_on_the_server(self) -> None:
        server = create_server()
        async with (
            Connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = task_from_result(
                await worker.call_tool(CREATE_TASK, create_task_arguments("Text."))
            )
            fetched = await TaskServer(events).get(created.task_id)

        assert fetched == created

    @pytest.mark.asyncio
    async def test_raises_the_servers_answer_for_an_unknown_task(self) -> None:
        server = create_server()
        async with Connection(lambda: connect(server), attempts=1) as events:
            with pytest.raises(NotFoundError, match="Unknown task_id: nope") as raised:
                _ = await TaskServer(events).get("nope")
        assert isinstance(raised.value.__cause__, ToolError)

    @pytest.mark.asyncio
    async def test_raises_a_fetch_failure_for_a_result_that_breaks_the_schema(
        self,
    ) -> None:
        server = create_server()
        server.add_middleware(InvalidResult())
        async with Connection(lambda: connect(server), attempts=1) as events:
            with pytest.raises(UnreadableError) as raised:
                _ = await TaskServer(events).get("any")
        assert isinstance(raised.value.__cause__, RuntimeError)


class TestSubscribe:
    @pytest.mark.asyncio
    async def test_delivers_only_completions_after_the_call(self) -> None:
        server = create_server()
        async with (
            Connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            _ = await create_and_complete(worker, "Before.")
            subscription = await TaskServer(events).subscribe()
            after = await create_and_complete(worker, "After.")

            assert await take_through(subscription, after.task_id) == [after.task_id]

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_server_is_there(
        self,
    ) -> None:
        server, emitter = malformed_server()
        async with Connection(lambda: connect(server), attempts=1) as events:
            subscription = await TaskServer(events).subscribe()
            await emitter.emit(Malformed(other=1), event_id="x")

            with pytest.raises(ValueError, match="task_id"):
                _ = await drain(subscription)

    @pytest.mark.asyncio
    async def test_ends_with_server_lost_when_the_server_goes_away(self) -> None:
        server = create_server()
        async with Connection(lambda: connect(server), attempts=1) as events:
            subscription = await TaskServer(events).subscribe()
            with tolerate_unclosed_push_stream():
                draining = asyncio.create_task(drain(subscription))
                await asyncio.sleep(0)
                await events.aclose()
                with pytest.raises(ServerLostError):
                    _ = await draining


class TestFollow:
    @pytest.mark.asyncio
    async def test_continues_after_a_server_loss_without_missing_a_completion(
        self,
    ) -> None:
        received, outage = await follow_through_outage(away_for=1)

        assert outage.missed is not None
        assert received[-1] == outage.missed

    @pytest.mark.asyncio
    async def test_retries_paced_by_the_sleep_while_the_server_stays_away(
        self,
    ) -> None:
        _received, outage = await follow_through_outage(away_for=3)

        assert outage.sleeps == [RETRY_INTERVAL_SECONDS] * 3

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_client_is_connected(
        self,
    ) -> None:
        server, emitter = malformed_server()
        async with Connection(lambda: connect(server), attempts=1) as events:
            following = await TaskServer(events).follow()
            await emitter.emit(Malformed(other=1), event_id="x")

            with pytest.raises(ValueError, match="task_id"):
                _ = await drain(following)


class TestResume:
    @pytest.mark.asyncio
    async def test_continues_after_the_cursor(self) -> None:
        server = create_server()
        async with (
            Connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            _ = await create_and_complete(worker, "First.")
            request = models.PollEventsRequest(
                params=models.PollEventsParams(name=TASK_COMPLETED)
            )
            position = await worker.session.send_request(
                request, models.PollEventsResult
            )
            second = await create_and_complete(worker, "Second.")
            resumed = await TaskServer(events).resume(position.cursor)
            received = await take_through(resumed, second.task_id)

        assert received == [second.task_id]
