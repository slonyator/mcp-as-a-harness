"""Session helpers shared by the connection tests: servers, sessions and pauses."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import (
    AbstractAsyncContextManager,
    aclosing,
    asynccontextmanager,
    suppress,
)
from functools import partial
from typing import Final, final

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    EventSubscription,
    models,
)
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from starlette.applications import Starlette

from mcp_harness.contract import TASK_CREATED, connection, subscribe, task_created_from
from mcp_harness.contract.connection import LOST_ERRORS, Session
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.client import INFO, LOST, REOPENED, WARN
from tests.support.http_server import RestartableMcpServer
from tests.support.unreachable import (
    STALL,
    Unanswered,
    error_responses,
    stalling_app,
)

type HttpClient = Client[StreamableHttpTransport]

POLL_SECONDS: Final = 0.01
STALL_TIMEOUT: Final = 0.2
GIVE_UP: Final = "could not connect to the MCP server after 3 attempts"
RECONNECTED_TWICE: Final = [
    (LOST, WARN, None),
    (REOPENED, INFO, 1),
    (LOST, WARN, None),
    (REOPENED, INFO, 1),
]


def worker(mcp: RestartableMcpServer) -> AbstractAsyncContextManager[HttpClient]:
    return Session.http(mcp.url, EventsClientExtension())


def session_on(
    mcp: RestartableMcpServer,
    *,
    attempts: int = 1,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    timeout: float | None = None,
) -> Session[StreamableHttpTransport]:
    connect = (
        partial(Session.http, mcp.url, EventsClientExtension())
        if timeout is None
        else partial(Session.http, mcp.url, EventsClientExtension(), timeout=timeout)
    )
    return Session(connect, attempts=attempts, sleep=sleep)


async def serve_error_responses(
    mcp: RestartableMcpServer, method: str, *, count: int
) -> None:
    await mcp.stop()
    app = create_server().http_app(path="/mcp")
    await mcp.start(error_responses(app, method, count=count))


@asynccontextmanager
async def error_responding_session(
    method: str, *, count: int
) -> AsyncGenerator[Session[StreamableHttpTransport]]:
    """A session of three attempts on a server whose next `count` `method`
    requests get an HTTP error response."""
    async with RestartableMcpServer() as mcp:
        await serve_error_responses(mcp, method, count=count)
        async with session_on(mcp, attempts=3) as session:
            yield session


@asynccontextmanager
async def session_and_worker() -> AsyncGenerator[
    tuple[Session[StreamableHttpTransport], HttpClient]
]:
    """A session and a separate worker client on one server."""
    with tolerate_unclosed_push_stream():
        async with (
            RestartableMcpServer() as mcp,
            session_on(mcp) as session,
            worker(mcp) as other,
        ):
            yield session, other


async def serve_stalling(mcp: RestartableMcpServer) -> None:
    await mcp.stop()
    await mcp.start(stalling_app())


async def stall_on(client: HttpClient) -> HttpClient:
    _ = await client.call_tool(STALL)
    return client


async def tool_names[TransportT: ClientTransport](
    client: Client[TransportT],
) -> set[str]:
    return {tool.name for tool in await client.list_tools()}


def recording_tool_names(
    runs: list[HttpClient],
) -> Callable[[HttpClient], Awaitable[set[str]]]:
    """An operation that records its client in `runs` and lists the tool names."""

    async def operation(client: HttpClient) -> set[str]:
        runs.append(client)
        return await tool_names(client)

    return operation


async def identity(client: HttpClient) -> HttpClient:
    return client


def disconnected() -> bool:
    return False


async def until_disconnected(client: HttpClient) -> None:
    for _ in range(int(EVENT_TIMEOUT / POLL_SECONDS)):
        if not client.is_connected():
            return
        await asyncio.sleep(POLL_SECONDS)
    msg = "the client never noticed its server stop"
    raise AssertionError(msg)


async def close(occurrences: AsyncGenerator[EventOccurrence]) -> None:
    async with aclosing(occurrences):
        pass


async def drain(occurrences: AsyncGenerator[EventOccurrence]) -> None:
    async with aclosing(occurrences):
        async for _occurrence in occurrences:
            pass


async def stop_under_open_feed(
    session: Session[StreamableHttpTransport], mcp: RestartableMcpServer
) -> None:
    """Stop the server while a stream is open, which is how a client notices it."""
    client = await session.call(identity)
    stream = subscribe(client, TASK_CREATED)
    draining = asyncio.create_task(drain(aiter(stream)))
    await asyncio.sleep(POLL_SECONDS)
    await mcp.stop()
    await until_disconnected(client)
    _ = draining.cancel()
    with suppress(asyncio.CancelledError, *LOST_ERRORS):
        await draining


def attempt_of(
    log: ReadableSpan,
) -> tuple[AttributeValue | None, AttributeValue | None]:
    assert log.attributes is not None
    return (log.attributes.get("attempt"), log.attributes.get("logfire.level_num"))


@final
class HeldSleep:
    """A sleep that sets `entered` and returns once `release` is set."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, _seconds: float) -> None:
        self.entered.set()
        _ = await self.release.wait()


@final
class Sleeps:
    """A pause that records its length and starts the server at pause `starts_at`."""

    def __init__(self, mcp: RestartableMcpServer, starts_at: int) -> None:
        self.mcp = mcp
        self.starts_at = starts_at
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        if len(self.seconds) == self.starts_at:
            await self.mcp.start()


async def next_id(occurrences: AsyncGenerator[EventOccurrence]) -> str:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return task_created_from(await anext(occurrences)).task_id


@final
class HeldPosition:
    """Connections whose first client keeps its first answer until `release`.

    The first request of that client is `follow`'s poll for the position.
    """

    def __init__(
        self, mcp: RestartableMcpServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self.mcp = mcp
        self.monkeypatch = monkeypatch
        self.clients: list[HttpClient] = []
        self.answered = asyncio.Event()
        self.release = asyncio.Event()

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[HttpClient]:
        async with worker(self.mcp) as client:
            if not self.clients:
                self.hold_next_answer(client)
            self.clients.append(client)
            yield client

    def hold_next_answer(self, client: HttpClient) -> None:
        async def held(
            request: models.PollEventsRequest,
            result_type: type[models.PollEventsResult],
        ) -> models.PollEventsResult:
            self.monkeypatch.delattr(client.session, "send_request")
            answer = await client.session.send_request(request, result_type)
            self.answered.set()
            _ = await self.release.wait()
            return answer

        self.monkeypatch.setattr(client.session, "send_request", held)


def record_subscribers(monkeypatch: pytest.MonkeyPatch) -> list[HttpClient]:
    """The clients `follow` feeds subscribe on from now, in order."""
    subscribed: list[HttpClient] = []

    def record(
        client: HttpClient, event_type: str, *, cursor: str | None
    ) -> EventSubscription:
        subscribed.append(client)
        return subscribe(client, event_type, cursor=cursor)

    monkeypatch.setattr(connection, "subscribe", record)
    return subscribed


def holding_app() -> tuple[Unanswered, Starlette]:
    """A new MCP server's app, and the middleware that can hold its requests."""
    held = Unanswered()
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(held)
    return held, server.http_app(path="/mcp")


async def serve_holding(mcp: RestartableMcpServer) -> Unanswered:
    """Serve a new MCP server whose requests `held` can hold without answering."""
    held, app = holding_app()
    await mcp.stop()
    await mcp.start(app)
    return held
