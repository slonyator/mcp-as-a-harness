import asyncio
import importlib.util
import socket
from contextlib import AbstractAsyncContextManager
from typing import Final

import pytest
import uvicorn
from fastapi import FastAPI
from fastmcp.client.transports import ClientTransport
from logfire.testing import CaptureLogfire
from mcp.client.extension import ClientExtension
from pydantic import BaseModel, InstanceOf, TypeAdapter

from mcp_harness.client import __main__ as entry
from mcp_harness.client.api import App
from mcp_harness.contract import Probe, Session
from mcp_harness.mcp_server import Instance
from mcp_harness.telemetry import Service
from tests.conftest import InMemoryClient, connect, tolerate_unclosed_push_stream
from tests.spans import ERROR_LEVEL, finished, logs
from tests.support.client import instrumentation_undone
from tests.support.ports import free_port

type Call = tuple[str | int | None, ...]
MODEL = "openai:gpt-test"
VARIABLES = (
    "MCP_URL",
    "CONNECT_ATTEMPTS",
    "CLIENT_HOST",
    "CLIENT_PORT",
)
_SERVE_FAILED: Final = "client agent failed to serve on {host}:{port}"
_CONNECTED: Final = "client agent connected"
_DISCONNECTED: Final = "client agent disconnected"


class ServerConfig(BaseModel):
    """The server settings that the entry point chooses.

    uvicorn types parts of its config with `Any`; the model reads them typed.
    """

    app: InstanceOf[FastAPI]
    host: str
    port: int
    timeout_graceful_shutdown: int


SERVER_CONFIG: Final = TypeAdapter(ServerConfig)


class ReviewerRecorder:
    """Stands in for the reviewer and records the model it gets."""

    def __init__(self) -> None:
        self.created: list[str] = []

    def __call__(self, model: str) -> None:
        self.created.append(model)


class ProbeRecorder:
    def __init__(self) -> None:
        self.urls: list[str] = []

    async def __call__(self, url: str, _timeout_seconds: float) -> None:
        self.urls.append(url)


def record_app(monkeypatch: pytest.MonkeyPatch, calls: list[Call]) -> None:
    """Record how the app is built, instrumented and run."""
    built: list[FastAPI] = []
    reviewers = ReviewerRecorder()
    build = App[ClientTransport].build
    probes = ProbeRecorder()

    def recording_build(self: App[ClientTransport]) -> FastAPI:
        _ = self.reviewer()
        asyncio.run(self.health())
        created = (
            str(self.connect()),
            probes.urls[0],
            reviewers.created[0],
            self.attempts,
        )
        calls.append(("create", *created))
        built.append(build(self))
        return built[0]

    def instrument_fastapi(target: FastAPI, *, excluded_urls: str) -> None:
        assert excluded_urls
        assert target is built[0]
        calls.append(("instrument fastapi",))

    def run(server: uvicorn.Server, sockets: list[socket.socket] | None = None) -> None:
        assert sockets is None
        config = SERVER_CONFIG.validate_python(server.config, from_attributes=True)
        assert config.app is built[0]
        timeout = config.timeout_graceful_shutdown
        calls.append(("run", config.host, config.port, timeout))

    def force_flush() -> bool:
        calls.append(("flush",))
        return True

    monkeypatch.setattr("mcp_harness.client.api.Reviewer", reviewers)
    monkeypatch.setattr(Probe, "check", probes)
    monkeypatch.setattr(App, "build", recording_build)
    monkeypatch.setattr("logfire.instrument_fastapi", instrument_fastapi)
    monkeypatch.setattr("uvicorn.Server.run", run)
    monkeypatch.setattr("logfire.force_flush", force_flush)


def record(monkeypatch: pytest.MonkeyPatch) -> list[Call]:
    calls: list[Call] = []
    record_app(monkeypatch, calls)

    def configure(service: Service) -> None:
        calls.append(("configure", service.name))

    def instrument_pydantic_ai() -> None:
        calls.append(("instrument pydantic-ai",))

    def http(
        url: str, *extensions: ClientExtension, timeout: float | None = None
    ) -> str:
        kinds = [type(extension).__name__ for extension in extensions]
        return f"client for {url} with {kinds} and timeout {timeout}"

    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", instrument_pydantic_ai)
    monkeypatch.setattr(Session, "http", staticmethod(http))
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return calls


def test_main_serves_the_instrumented_app_with_defaults(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    monkeypatch.setenv("MODEL", MODEL)
    calls = record(monkeypatch)
    entry.main()
    url = "http://127.0.0.1:8000/mcp"
    client = f"client for {url} with ['EventsClientExtension'] and timeout 10.0"
    assert calls == [
        ("configure", "client-agent"),
        ("instrument pydantic-ai",),
        ("create", client, url, MODEL, 20),
        ("instrument fastapi",),
        ("run", "127.0.0.1", 8001, 5),
        ("flush",),
    ]
    assert logs(capfire, _SERVE_FAILED) == []


def test_main_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL", MODEL)
    calls = record(monkeypatch)
    url = "http://mcp-server:8000/mcp"
    monkeypatch.setenv("MCP_URL", url)
    monkeypatch.setenv("CONNECT_ATTEMPTS", "3")
    monkeypatch.setenv("CLIENT_HOST", "::1")
    monkeypatch.setenv("CLIENT_PORT", "9000")
    entry.main()
    client = f"client for {url} with ['EventsClientExtension'] and timeout 10.0"
    assert ("create", client, url, MODEL, 3) in calls
    assert calls[-2] == ("run", "::1", 9000, 5)


@pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
def test_main_exits_when_model_missing(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("MODEL", raising=False)
    else:
        monkeypatch.setenv("MODEL", value)
    calls = record(monkeypatch)
    with pytest.raises(SystemExit) as exited:
        entry.main()
    assert isinstance(exited.value.code, str)
    assert "MODEL" in exited.value.code
    assert [call[0] for call in calls] == ["configure", "instrument pydantic-ai"]


def test_main_module_entry_point(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL", MODEL)
    calls = record(monkeypatch)
    spec = importlib.util.spec_from_file_location("__main__", entry.__file__)
    assert spec is not None
    assert spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert calls[-2:] == [("run", "127.0.0.1", 8001, 5), ("flush",)]


def test_main_flushes_when_the_server_fails_to_start(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    monkeypatch.setenv("MODEL", MODEL)
    calls = record(monkeypatch)

    def fail_to_start(
        _server: uvicorn.Server, _sockets: list[socket.socket] | None = None
    ) -> None:
        raise SystemExit(3)

    monkeypatch.setattr("uvicorn.Server.run", fail_to_start)
    with pytest.raises(SystemExit):
        entry.main()
    assert calls[-1] == ("flush",)
    [failure] = logs(capfire, _SERVE_FAILED)
    attributes = failure.attributes or {}
    assert attributes["logfire.level_num"] == ERROR_LEVEL
    assert (attributes["host"], attributes["port"]) == ("127.0.0.1", 8001)


def lifecycle_records(capfire: CaptureLogfire) -> list[str]:
    """The lifecycle and failure logs, in the order the client emitted them."""
    names = (_CONNECTED, _DISCONNECTED, _SERVE_FAILED)
    return [span.name for span in finished(capfire, "") if span.name in names]


def keep_capture(_service: Service) -> None:
    """Leave the capture that the test reads in place."""


def serve_over_in_memory_mcp(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> list[list[str]]:
    """Run the entry point against an in-memory MCP server and a test model.

    Returns the lifecycle records that each flush found.
    """
    source = Instance.create()
    at_flush: list[list[str]] = []

    def in_memory(
        _url: str, *_extensions: ClientExtension, timeout: float | None = None
    ) -> AbstractAsyncContextManager[InMemoryClient]:
        assert timeout is not None
        return connect(source)

    def force_flush() -> bool:
        at_flush.append(lifecycle_records(capfire))
        return True

    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MODEL", "test")
    monkeypatch.setattr(Session, "http", staticmethod(in_memory))
    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", keep_capture)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", lambda: None)
    monkeypatch.setattr("logfire.force_flush", force_flush)
    return at_flush


def test_main_fails_once_when_the_port_is_occupied(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    at_flush = serve_over_in_memory_mcp(monkeypatch, capfire)
    port = free_port()
    with socket.socket() as occupant:
        occupant.bind(("127.0.0.1", port))
        occupant.listen()
        monkeypatch.setenv("CLIENT_PORT", str(port))
        with (
            tolerate_unclosed_push_stream(),
            instrumentation_undone(monkeypatch),
            pytest.raises(SystemExit) as exited,
        ):
            entry.main()

    assert exited.value.code == 3
    [failure] = logs(capfire, _SERVE_FAILED)
    assert (failure.attributes or {})["port"] == port
    expected = [_CONNECTED, _DISCONNECTED, _SERVE_FAILED]
    assert lifecycle_records(capfire) == expected
    assert at_flush == [expected]
