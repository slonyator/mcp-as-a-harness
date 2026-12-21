"""The MCP server ends its event streams when a signal stops it."""

import asyncio
import signal
import threading
from collections.abc import AsyncGenerator, Generator
from types import FrameType

import httpx2
import pytest
import uvicorn
from fastmcp import Client, FastMCP
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse
from uvicorn.lifespan.on import LifespanOn

from mcp_harness import telemetry
from mcp_harness.contract import MCP_ERROR, TASK_CREATED, Session, UnavailableError
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records
from tests.support.asgi import AsgiValue, lifespan
from tests.support.http_server import RestartableMcpServer, entry_point_app
from tests.support.sessions import drain
from tests.support.streams import OPEN_SUBSCRIPTION
from tests.support.tasks import STREAM_ENDED, ending_tasks, start_task
from tests.support.unreachable import Unanswered

_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)


@pytest.fixture(name="received")
def record_stop_signals() -> Generator[list[int]]:
    """The stop signals that reach the handlers in place before the server's.

    Uvicorn raises a captured signal again once it has shut down; without a
    handler of its own the test process would end.
    """
    signals: list[int] = []

    def note(signum: int, _frame: FrameType | None) -> None:
        signals.append(signum)

    previous = {signum: signal.signal(signum, note) for signum in _STOP_SIGNALS}
    try:
        yield signals
    finally:
        for signum, handler in previous.items():
            _ = signal.signal(signum, handler)


@pytest.mark.asyncio
@pytest.mark.parametrize("signum", _STOP_SIGNALS)
async def test_a_stop_ends_an_event_stream_and_still_answers_a_request_in_flight(
    monkeypatch: pytest.MonkeyPatch,
    capfire: CaptureLogfire,
    received: list[int],
    signum: signal.Signals,
) -> None:
    held = Unanswered()
    server = Instance.create()
    server.add_middleware(held)

    def create(*, result_timeout_seconds: float) -> FastMCP[None]:
        del result_timeout_seconds
        return server

    monkeypatch.setattr(Instance, "create", staticmethod(create))
    async with ending_tasks(server):
        mcp = RestartableMcpServer()
        await mcp.start(entry_point_app(monkeypatch))
        try:
            with (
                tolerate_unclosed_push_stream(),
                telemetry.ExpectedOutcomes((STREAM_ENDED,)),
            ):
                async with (
                    asyncio.timeout(EVENT_TIMEOUT),
                    Session(
                        lambda: Session.http(mcp.url, EventsClientExtension()),
                        attempts=1,
                    ) as session,
                    Session.http(mcp.url) as client,
                ):
                    feed = await session.follow(TASK_CREATED)
                    following = asyncio.create_task(drain(aiter(feed)))
                    await feed.wait_active()
                    task = await start_task(client)
                    held.hold("tasks/get")
                    reading = asyncio.create_task(task.status())
                    _ = await held.held.wait()
                    signal.raise_signal(signum)
                    await mcp.drain()
                    [loss] = await asyncio.gather(following, return_exceptions=True)
                    read_was_open = not reading.done()
                    held.release()
                    status = await reading
        finally:
            await mcp.stop()
    assert isinstance(loss, UnavailableError)
    assert read_was_open
    assert status.status == "working"
    assert received == [signum]
    assert error_records(capfire) == []


@pytest.mark.asyncio
async def test_a_stop_leaves_an_open_response_that_is_no_event_stream_to_finish(
    monkeypatch: pytest.MonkeyPatch, received: list[int]
) -> None:
    release = asyncio.Event()

    async def chunks() -> AsyncGenerator[bytes]:
        yield b"first "
        _ = await release.wait()
        yield b"last"

    async def answer(_request: Request) -> Response:
        return StreamingResponse(chunks())

    app = entry_point_app(monkeypatch)
    app.add_route("/slow", answer)
    mcp = RestartableMcpServer()
    await mcp.start(app)
    try:
        async with (
            asyncio.timeout(EVENT_TIMEOUT),
            httpx2.AsyncClient(trust_env=False) as http,
            http.stream(
                "GET",
                mcp.url.removesuffix("/mcp") + "/slow",
                headers={"mcp-method": "tools/call"},
            ) as response,
        ):
            body: list[bytes] = []
            async for chunk in response.aiter_bytes():
                body.append(chunk)
                if not release.is_set():
                    signal.raise_signal(signal.SIGTERM)
                    await mcp.drain()
                    release.set()
    finally:
        await mcp.stop()
    assert b"".join(body) == b"first last"
    assert received == [signal.SIGTERM]


@pytest.mark.asyncio
async def test_a_refused_event_stream_is_answered_with_its_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mcp = RestartableMcpServer()
    await mcp.start(entry_point_app(monkeypatch))

    async def refusal(client: Client[StreamableHttpTransport]) -> str:
        with pytest.raises(MCP_ERROR, match="Unknown event") as refused:
            await drain(aiter(OPEN_SUBSCRIPTION(client, "no.such.event")))
        return refused.value.error.message

    try:
        with tolerate_unclosed_push_stream():
            async with (
                asyncio.timeout(EVENT_TIMEOUT),
                Session.http(mcp.url, EventsClientExtension()) as client,
            ):
                message = await refusal(client)
    finally:
        await mcp.stop()
    assert message == "Unknown event: no.such.event"


@pytest.mark.asyncio
async def test_the_signal_handlers_are_restored_when_the_lifespan_ends(
    monkeypatch: pytest.MonkeyPatch, received: list[int]
) -> None:
    app = entry_point_app(monkeypatch)
    before = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
    state: dict[str, AsgiValue] = {}
    async with lifespan(app, state):
        during = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
        for signum in _STOP_SIGNALS:
            signal.raise_signal(signum)
    after = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
    assert all(
        wrapped != original for wrapped, original in zip(during, before, strict=True)
    )
    assert received == list(_STOP_SIGNALS)
    assert after == before


def test_a_forced_exit_leaves_the_prior_signal_handlers_in_place(
    monkeypatch: pytest.MonkeyPatch, received: list[int]
) -> None:
    server = uvicorn.Server(uvicorn.Config(entry_point_app(monkeypatch)))
    before = [signal.getsignal(signum) for signum in _STOP_SIGNALS]

    async def force_the_exit() -> None:
        with server.capture_signals():
            server.config.load()
            running = LifespanOn(server.config)
            async with asyncio.timeout(EVENT_TIMEOUT):
                await running.startup()
            signal.raise_signal(signal.SIGINT)
            signal.raise_signal(signal.SIGINT)

    asyncio.run(force_the_exit())
    after = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
    assert server.force_exit
    assert received == [signal.SIGINT, signal.SIGINT]
    assert after == before


@pytest.mark.asyncio
async def test_a_server_outside_the_main_thread_leaves_the_signal_handlers_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = entry_point_app(monkeypatch)
    before = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
    served: list[tuple[bool, bool]] = []

    async def serve() -> None:
        async with lifespan(app, {}):
            during = [signal.getsignal(signum) for signum in _STOP_SIGNALS]
            in_main_thread = threading.current_thread() is threading.main_thread()
            served.append((in_main_thread, during == before))

    def run() -> None:
        asyncio.run(serve())

    async with asyncio.timeout(EVENT_TIMEOUT):
        await asyncio.to_thread(run)
    assert served == [(False, True)]
