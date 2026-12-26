"""The event agent's entry point."""

import asyncio
import importlib.util
import signal
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from types import TracebackType
from typing import Self, final

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport, FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp.client.extension import ClientExtension

from mcp_harness.contract import (
    Session,
    UnavailableError,
    connection,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent import running
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.tasks import Worker
from mcp_harness.telemetry import Outcome, Service
from tests.conftest import (
    InMemoryClient,
)
from tests.spans import (
    ERROR_LEVEL,
    exception_types,
    logs,
)
from tests.support.client import INFO
from tests.support.unreachable import down_server

type Step = tuple[str, ...] | tuple[str, tuple[Outcome, ...]]


@final
class Entry:
    """Records each step of the entry point; connects to `server`."""

    def __init__(self, server: FastMCP[None]) -> None:
        self.steps: list[Step] = []
        self.server = server

    def configure(self, service: Service) -> None:
        self.steps.append(("configure", service.name))

    def flush(self) -> None:
        self.steps.append(("flush",))

    def instrument_pydantic_ai(self) -> None:
        self.steps.append(("instrument",))

    def expected_outcomes(self, outcomes: Iterable[Outcome]) -> Expect:
        return Expect(self.steps, tuple(outcomes))

    @asynccontextmanager
    async def http(
        self, url: str, *_extensions: ClientExtension
    ) -> AsyncGenerator[InMemoryClient]:
        self.steps.append(("connect", url))
        extensions = [EventsClientExtension(), SkillsClientExtension()]
        client = Client(FastMCPTransport(self.server), extensions=extensions)
        async with client:
            yield client

    async def listen(self) -> None:
        self.steps.append(("listen",))


@final
class Expect:
    """Records the outcomes the entry point expects when it enters the scope."""

    def __init__(self, steps: list[Step], outcomes: tuple[Outcome, ...]) -> None:
        self.steps = steps
        self.outcomes = outcomes

    def __enter__(self) -> Self:
        self.steps.append(("expect", self.outcomes))
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc, traceback)


def record(
    monkeypatch: pytest.MonkeyPatch, server: FastMCP[None] | None = None
) -> list[Step]:
    fakes = Entry(server or Instance.create())

    def configure(service: Service) -> None:
        fakes.configure(service)

    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr(
        "mcp_harness.telemetry.Service.flush",
        fakes.flush,
    )
    monkeypatch.setattr("logfire.instrument_pydantic_ai", fakes.instrument_pydantic_ai)
    monkeypatch.setattr(
        "mcp_harness.telemetry.ExpectedOutcomes", fakes.expected_outcomes
    )
    monkeypatch.setattr(Session, "http", staticmethod(fakes.http))
    monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(Listener, "run", fakes.listen)
    for name in ("MCP_URL", "CONNECT_ATTEMPTS", "WORKER_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MODEL", "test")
    return fakes.steps


def test_main_configures_before_instrumenting_and_serving(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    steps = record(monkeypatch)
    url = "http://user-marker:password-marker@mcp-server:8000/mcp?token=query-marker"
    monkeypatch.setenv("MCP_URL", url)
    monkeypatch.setenv("CONNECT_ATTEMPTS", "4")
    servers: list[str] = []

    names: list[str | None] = []

    def worker(model: str, *, server: str, name: str | None) -> Worker:
        servers.append(server)
        names.append(name)
        return Worker(model, server=server, name=name)

    monkeypatch.setattr(entry, "Worker", worker)
    entry.main()
    assert steps == [
        ("configure", "server-agent"),
        ("instrument",),
        ("expect", running.EXPECTED_OUTCOMES),
        ("connect", url),
        ("listen",),
        ("flush",),
    ]
    assert servers == [url]
    assert names == [None]
    [starting] = logs(capfire, "event agent starting")
    attributes = starting.attributes or {}
    assert attributes["logfire.level_num"] == INFO
    assert attributes["model"] == "test"
    assert "server" not in attributes
    exported = f"{starting.name} {dict(attributes)}"
    assert "user-marker" not in exported
    assert "password-marker" not in exported
    assert "query-marker" not in exported
    assert attributes["attempts"] == 4


def test_a_worker_id_names_the_service_and_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("WORKER_ID", "worker-agent-2")
    names: list[str | None] = []

    def worker(model: str, *, server: str, name: str | None) -> Worker:
        names.append(name)
        return Worker(model, server=server, name=name)

    monkeypatch.setattr(entry, "Worker", worker)
    entry.main()
    assert steps[:2] == [("configure", "worker-agent-2"), ("instrument",)]
    assert names == ["worker-agent-2"]


def test_missing_model_exits_with_message(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    steps = record(monkeypatch)
    monkeypatch.delenv("MODEL")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "MODEL is not set" in str(exit_info.value.code)
    assert steps == [("configure", "server-agent"), ("instrument",)]
    assert logs(capfire, "event agent starting") == []


def test_an_invalid_environment_exits_under_the_worker_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("WORKER_ID", "worker-agent-2")
    monkeypatch.setenv("CONNECT_ATTEMPTS", "none")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "CONNECT_ATTEMPTS" in str(exit_info.value.code)
    assert steps == [("configure", "worker-agent-2"), ("instrument",)]


def test_missing_provider_key_exits_with_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("MODEL", "openai:gpt-test")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "OPENAI_API_KEY" in str(exit_info.value.code)
    assert [step[0] for step in steps] == ["configure", "instrument"]


def test_exhausted_retries_exit_non_zero(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    down = down_server()
    steps = record(monkeypatch, down)
    monkeypatch.setenv("CONNECT_ATTEMPTS", "3")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert (
        exit_info.value.code == "could not connect to the MCP server after 3 attempts"
    )
    assert [step[0] for step in steps].count("connect") == 3
    [failed] = logs(capfire, "event agent failed")
    assert (failed.attributes or {})["logfire.level_num"] == ERROR_LEVEL
    attributes = failed.attributes or {}
    assert attributes["error_type"] == UnavailableError.__qualname__
    assert exception_types(failed) == []
    exported = f"{failed.name} {dict(attributes)}"
    assert "could not connect" not in exported


def test_script_entry_calls_main(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.delenv("MODEL")
    found = importlib.util.find_spec(entry.__name__)
    assert found is not None
    assert found.origin is not None
    as_script = importlib.util.spec_from_file_location("__main__", found.origin)
    assert as_script is not None
    assert as_script.loader is not None
    with pytest.raises(SystemExit, match="MODEL"):
        as_script.loader.exec_module(importlib.util.module_from_spec(as_script))
    assert steps == [("configure", "server-agent"), ("instrument",)]


def test_sigterm_stops_the_listener_and_flushes_after_session_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)

    async def listening(_listener: Listener[ClientTransport]) -> None:
        signal.raise_signal(signal.SIGTERM)
        await asyncio.Future()

    monkeypatch.setattr(Listener, "run", listening)
    entry.main()

    assert steps[-1] == ("flush",)


def test_listener_error_propagates_after_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)

    async def broken(_listener: Listener[ClientTransport]) -> None:
        raise RuntimeError("listener broke")

    monkeypatch.setattr(Listener, "run", broken)
    with pytest.raises(RuntimeError, match="listener broke"):
        entry.main()

    assert steps[-1] == ("flush",)


def test_unrelated_listener_cancellation_propagates_after_flush(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    steps = record(monkeypatch)

    async def cancelled(_listener: Listener[ClientTransport]) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(Listener, "run", cancelled)
    with pytest.raises(asyncio.CancelledError):
        entry.main()

    assert steps[-1] == ("flush",)
    assert logs(capfire, "event agent failed") == []
