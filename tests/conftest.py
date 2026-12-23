"""Shared in-memory MCP helpers and fixtures for every test package."""

import asyncio
import gc
import os
import warnings
from collections.abc import AsyncGenerator, Generator
from contextlib import aclosing, asynccontextmanager, contextmanager
from typing import final

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport, FastMCPTransport
from fastmcp_events import EventOccurrence, EventsClientExtension, EventSubscription
from logfire import Logfire
from logfire.testing import CaptureLogfire
from pydantic_ai import models
from sse_starlette.sse import AppStatus

from mcp_harness.contract import WorkerRole
from tests.capture import SessionCapture, memory_capture
from tests.support.streams import OPEN_SUBSCRIPTION
from tests.trace_roots import TraceRoots

pytest_plugins = ("tests.watchdog", "pytester")


@final
class Tolerance:
    """Reference-counted owner of the process-global warnings filter."""

    def __init__(self) -> None:
        self.users: int = 0
        self.used: bool = False
        self.scope: warnings.catch_warnings[None] = warnings.catch_warnings()


type InMemoryClient = Client[FastMCPTransport]
EVENT_TIMEOUT = 5.0
ACTIVATION_POLLS = 500
ACTIVATION_POLL_SECONDS = 0.01
UNCLOSED_STREAM = "Unclosed <MemoryObjectReceiveStream at "
UNCLOSED_SEND_STREAM = (
    "Unclosed <MemoryObjectSendStream at [0-9a-f]+>$:ResourceWarning:"
    "anyio[.]streams[.]memory$"
)
SEND_TELEMETRY_ENV = "SEND_TELEMETRY"
TELEMETRY_SERVICE = "mcp-harness-tests"
RUN_ID_ENV = "TELEMETRY_RUN_ID"
SENT_KEY = pytest.StashKey[SessionCapture]()
tolerance = Tolerance()


@pytest.fixture(scope="session")
def session_capture(
    logfire_pytest: Logfire, request: pytest.FixtureRequest
) -> Generator[SessionCapture | None]:
    """The run-wide Logfire configuration when telemetry is sent, else nothing.

    Teardown flushes the code's spans and the plugin's test spans and fails the
    run when either flush times out.
    """
    if os.environ.get(SEND_TELEMETRY_ENV) != "1":
        yield None
        return
    session = SessionCapture(
        send=True, service_name=TELEMETRY_SERVICE, plugin=logfire_pytest
    )
    request.config.stash[SENT_KEY] = session
    yield session
    flushed = session.flush()
    pytest_flushed = logfire_pytest.force_flush()
    if not (flushed and pytest_flushed):
        pytest.fail("Logfire did not flush the run's telemetry before the timeout")


def pytest_terminal_summary(
    terminalreporter: pytest.TerminalReporter, config: pytest.Config
) -> None:
    """Say how many traces and records a telemetry run exported, once it ended.

    The line comes after the session span has closed; a verifier compares the
    run's Logfire trace count with it only once they are equal.
    """
    session = config.stash.get(SENT_KEY, None)
    if session is None:
        return
    flushed = session.flush()
    run_id = os.environ.get(RUN_ID_ENV, "unknown")
    terminalreporter.write_line(f"telemetry run {run_id} {session.summary()}")
    if not flushed:
        terminalreporter.write_line("telemetry flush timed out")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Ignore the push stream's unclosed send side in every test.

    The fastmcp-events client opens a push stream before it starts the task that
    closes it. A reconnect after the session's task group ended raises there
    and leaves the send side open until garbage collection warns.
    """
    for item in items:
        item.add_marker(pytest.mark.filterwarnings(f"ignore:{UNCLOSED_SEND_STREAM}"))


def pytest_configure(config: pytest.Config) -> None:
    """Give every test's span a trace of its own."""
    _ = config.pluginmanager.register(TraceRoots())


@pytest.fixture(name="capfire")
def capture_logfire(session_capture: SessionCapture | None) -> CaptureLogfire:
    """Capture Logfire in memory; a run that sends telemetry keeps one export."""
    if session_capture is None:
        return memory_capture()
    return session_capture.capture()


@pytest.fixture(autouse=True)
def isolate(capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch) -> None:
    """Block real model requests and capture Logfire in memory for every test."""
    monkeypatch.setattr(models, "ALLOW_MODEL_REQUESTS", False)
    _ = capfire


@pytest.fixture(autouse=True)
def forget_server_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let no test inherit the stop of a server an earlier test ended.

    The event-stream library notes a stopped server for the whole process and
    then ends every stream it serves at once.
    """
    monkeypatch.setattr(AppStatus, "should_exit", False)


@pytest.fixture(autouse=True)
def collect_held_streams() -> Generator[None]:
    """Collect the push streams a test still held when its tolerance ended.

    Only a test that used the tolerance pays for the collection, which runs in a
    tolerance of its own. Left to the end of the session, those streams would
    warn when neither that nor the test's filter for the send side is in place.
    """
    yield
    if tolerance.used:
        with tolerate_unclosed_push_stream():
            pass
        tolerance.used = False


@asynccontextmanager
async def connect(server: FastMCP[None]) -> AsyncGenerator[InMemoryClient]:
    """Connect an in-memory worker client with the Events extension to `server`."""
    extensions = [EventsClientExtension(), WorkerRole()]
    client = Client(FastMCPTransport(server), extensions=extensions)
    async with client:
        yield client


@asynccontextmanager
async def requester(server: FastMCP[None]) -> AsyncGenerator[InMemoryClient]:
    """Connect as `connect` does, but as a client that is no worker."""
    extensions = [EventsClientExtension()]
    client = Client(FastMCPTransport(server), extensions=extensions)
    async with client:
        yield client


async def wait_until_active(subscription: EventSubscription) -> None:
    """Wait until the server has opened the stream and sent its start cursor."""
    for _ in range(ACTIVATION_POLLS):
        if subscription.cursor is not None:
            return
        await asyncio.sleep(ACTIVATION_POLL_SECONDS)
    msg = f"subscription to {subscription.name} never became active"
    raise AssertionError(msg)


@contextmanager
def tolerate_unclosed_push_stream() -> Generator[None]:
    """Ignore the push-stream ResourceWarning; reentrant across tasks.

    The first scope in installs the filter and the last one out restores it,
    so overlapping or out-of-order scopes in different tasks stay protected.
    The last one out also collects garbage, so a stream kept alive by a
    reference cycle warns while the filter is still in place.

    The fastmcp-events client never closes a push stream's receive side. It
    leaves the send side open too when the server ended a stream and the client
    reopens it after its own session closed. The client keeps that side
    registered, so it lives as long as the test holds the client, past this
    scope; `collect_held_streams` collects it after the test.
    """
    tolerance.used = True
    if tolerance.users == 0:
        tolerance.scope = warnings.catch_warnings()
        tolerance.scope.__enter__()
        warnings.filterwarnings("ignore", UNCLOSED_STREAM, ResourceWarning)
    tolerance.users += 1
    try:
        yield
    finally:
        tolerance.users -= 1
        if tolerance.users == 0:
            _ = gc.collect()
            tolerance.scope.__exit__(None, None, None)


async def collect(subscription: EventSubscription, count: int) -> list[EventOccurrence]:
    """Receive exactly `count` occurrences, then end the subscription."""
    received: list[EventOccurrence] = []
    with tolerate_unclosed_push_stream():
        async with aclosing(aiter(subscription)) as occurrences:
            while len(received) < count:
                received.append(await anext(occurrences))
    return received


async def listen[TransportT: ClientTransport](
    client: Client[TransportT], event_type: str, count: int = 1
) -> asyncio.Task[list[EventOccurrence]]:
    """Subscribe with push delivery and return once the stream is active."""
    opened = OPEN_SUBSCRIPTION(client, event_type)
    received = asyncio.create_task(collect(opened, count))
    await wait_until_active(opened)
    return received
