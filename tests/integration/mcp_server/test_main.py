import asyncio
import importlib.util
import threading
from collections.abc import Callable, Iterable
from functools import partial
from types import TracebackType
from typing import Self, cast, final

import logfire
import pytest
from fastmcp import FastMCP
from starlette.middleware import Middleware

from mcp_harness.mcp_server import __main__ as entry
from mcp_harness.mcp_server import create_server as real_create_server
from mcp_harness.telemetry import Outcome, Service
from tests.conftest import EVENT_TIMEOUT
from tests.support.asgi import ASGIApp, Message, Receive, Scope, Send

type Call = (
    tuple[str, str, str | bool | None, int | None, str | None]
    | tuple[str, tuple[Outcome, ...]]
)


@final
class Expect:
    """Records the outcomes the entry point expects when it enters the scope."""

    def __init__(self, calls: list[Call], outcomes: Iterable[Outcome]) -> None:
        self.calls = calls
        self.outcomes = tuple(outcomes)

    def __enter__(self) -> Self:
        self.calls.append(("expect", self.outcomes))
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc, traceback)


@final
class RecordingService:
    def __init__(
        self,
        calls: list[Call],
        service_name: str,
        *,
        distributed_tracing: bool | None = None,
    ) -> None:
        self.calls = calls
        self.service_name = service_name
        self.distributed_tracing = distributed_tracing

    def configure(self) -> None:
        self.calls.append(
            ("configure", self.service_name, self.distributed_tracing, None, None)
        )

    def flush(self) -> None:
        _ = logfire.force_flush()


def wrap_in(layer: Middleware, app: ASGIApp) -> ASGIApp:
    factory = cast("Callable[[ASGIApp, Service], ASGIApp]", layer.cls)
    return factory(app, cast("Service", layer.kwargs["service"]))


def record(
    monkeypatch: pytest.MonkeyPatch, layers: list[Middleware] | None = None
) -> list[Call]:
    recorded: list[Call] = []

    def run(
        _self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
    ) -> None:
        recorded.append(("run", transport, host, port, path))
        if layers is not None:
            layers.extend(middleware)

    def expected_outcomes(outcomes: Iterable[Outcome]) -> Expect:
        return Expect(recorded, outcomes)

    monkeypatch.delenv(entry.RESULT_TIMEOUT_ENV, raising=False)
    monkeypatch.setattr(
        "mcp_harness.telemetry.Service", partial(RecordingService, recorded)
    )
    monkeypatch.setattr("mcp_harness.telemetry.ExpectedOutcomes", expected_outcomes)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    return recorded


def test_main_configures_telemetry_before_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MCP_HARNESS_HOST", raising=False)
    calls = record(monkeypatch)
    entry.main()
    assert calls == [
        ("configure", "mcp-server", True, None, None),
        ("expect", entry.EXPECTED_OUTCOMES),
        ("run", "http", "127.0.0.1", 8000, "/mcp"),
    ]


def test_main_reads_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HARNESS_HOST", "10.0.0.5")
    calls = record(monkeypatch)
    entry.main()
    assert calls[-1] == ("run", "http", "10.0.0.5", 8000, "/mcp")


def test_module_runs_main_as_script(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MCP_HARNESS_HOST", raising=False)
    calls = record(monkeypatch)
    source = importlib.util.find_spec("mcp_harness.mcp_server.__main__")
    assert source is not None
    assert source.origin is not None
    script = importlib.util.spec_from_file_location("__main__", source.origin)
    assert script is not None
    assert script.loader is not None
    script.loader.exec_module(importlib.util.module_from_spec(script))
    assert [call[0] for call in calls] == ["configure", "expect", "run"]


def record_timeout(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    timeouts: list[float] = []

    def create_server(*, result_timeout_seconds: float) -> FastMCP[None]:
        timeouts.append(result_timeout_seconds)
        return real_create_server(result_timeout_seconds=result_timeout_seconds)

    monkeypatch.setattr("mcp_harness.mcp_server.__main__.create_server", create_server)
    return timeouts


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 300.0), ("", 300.0), ("2.5", 2.5), ("899.5", 899.5)],
    ids=["unset", "blank", "small", "large"],
)
def test_main_passes_the_result_timeout(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: float
) -> None:
    calls = record(monkeypatch)
    timeouts = record_timeout(monkeypatch)
    if raw is not None:
        monkeypatch.setenv(entry.RESULT_TIMEOUT_ENV, raw)
    entry.main()
    assert timeouts == [expected]
    assert [call[0] for call in calls] == ["configure", "expect", "run"]


@pytest.mark.parametrize("raw", ["abc", "0", "-1", "900", "1e3", "nan", "inf"])
def test_main_exits_on_an_invalid_result_timeout_before_serving(
    monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    calls = record(monkeypatch)
    monkeypatch.setenv(entry.RESULT_TIMEOUT_ENV, raw)
    with pytest.raises(SystemExit) as exited:
        entry.main()
    assert isinstance(exited.value.code, str)
    assert "MCP_HARNESS_RESULT_TIMEOUT_SECONDS" in exited.value.code
    assert calls == [("configure", "mcp-server", True, None, None)]


async def drive_shutdown_acknowledgment(
    monkeypatch: pytest.MonkeyPatch, ack: str
) -> None:
    layers: list[Middleware] = []
    _ = record(monkeypatch, layers)
    loop = asyncio.get_running_loop()
    flushing = asyncio.Event()
    release = threading.Event()
    forwarded: list[Message] = []

    def force_flush() -> bool:
        _ = loop.call_soon_threadsafe(flushing.set)
        return release.wait(EVENT_TIMEOUT)

    async def downstream(scope: Scope, receive: Receive, send: Send) -> None:
        _ = scope
        _ = await receive()
        await send({"type": "lifespan.startup.complete"})
        _ = await receive()
        await send({"type": ack})

    incoming: list[Message] = [
        {"type": "lifespan.startup"},
        {"type": "lifespan.shutdown"},
    ]

    async def receive() -> Message:
        return incoming.pop(0)

    async def send(message: Message) -> None:
        forwarded.append(message)

    monkeypatch.setattr("logfire.force_flush", force_flush)
    entry.main()
    [layer] = layers
    app = wrap_in(layer, downstream)
    running = asyncio.ensure_future(app({"type": "lifespan"}, receive, send))
    try:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await flushing.wait()
        before_release = forwarded.copy()
    finally:
        release.set()
        await asyncio.wait_for(running, EVENT_TIMEOUT)

    assert before_release == [
        {"type": "lifespan.startup.complete"},
    ]
    assert forwarded == [*before_release, {"type": ack}]


@pytest.mark.asyncio
async def test_http_traffic_passes_through_shutdown_middleware(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    layers: list[Middleware] = []
    _ = record(monkeypatch, layers)
    entry.main()
    [layer] = layers
    called = asyncio.Event()

    async def downstream(scope: Scope, receive: Receive, send: Send) -> None:
        _ = (scope, receive, send)
        called.set()

    async def unused_receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def unused_send(_message: Message) -> None:
        return None

    await wrap_in(layer, downstream)({"type": "http"}, unused_receive, unused_send)

    assert called.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ack", ["lifespan.shutdown.complete", "lifespan.shutdown.failed"]
)
async def test_shutdown_acknowledgment_waits_for_the_flush(
    monkeypatch: pytest.MonkeyPatch, ack: str
) -> None:
    await drive_shutdown_acknowledgment(monkeypatch, ack)
