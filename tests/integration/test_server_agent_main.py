"""The event agent's entry point."""

import asyncio
import importlib.util
import signal
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from functools import partial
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
    connection,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.events import Listener
from mcp_harness.telemetry import Outcome
from tests.conftest import (
    InMemoryClient,
    tolerate_unclosed_push_stream,
)
from tests.support.client import wait_for_logs
from tests.support.server_agent import RESULT, RecordingModel, connect_agent
from tests.support.tasks import ended, outcome_of, start_task
from tests.support.unreachable import down_server

type Step = tuple[str, ...] | tuple[str, tuple[Outcome, ...]]


@final
class Entry:
    """Records each step of the entry point; connects to `server`."""

    def __init__(self, server: FastMCP[None]) -> None:
        self.steps: list[Step] = []
        self.server = server

    def configure(self, service_name: str) -> None:
        self.steps.append(("configure", service_name))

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
    fakes = Entry(server or create_server())
    monkeypatch.setattr("mcp_harness.telemetry.configure", fakes.configure)
    monkeypatch.setattr(
        "mcp_harness.telemetry.flush", lambda: fakes.steps.append(("flush",))
    )
    monkeypatch.setattr("logfire.instrument_pydantic_ai", fakes.instrument_pydantic_ai)
    monkeypatch.setattr(
        "mcp_harness.telemetry.ExpectedOutcomes", fakes.expected_outcomes
    )
    monkeypatch.setattr(Session, "http", staticmethod(fakes.http))
    monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(Listener, "run", fakes.listen)
    for name in ("MCP_HARNESS_MCP_URL", "MCP_HARNESS_CONNECT_ATTEMPTS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MCP_HARNESS_MODEL", "test")
    return fakes.steps


def test_main_configures_before_instrumenting_and_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)
    entry.main()
    assert steps == [
        ("configure", "server-agent"),
        ("instrument",),
        ("expect", entry.EXPECTED_OUTCOMES),
        ("connect", "http://127.0.0.1:8000/mcp"),
        ("listen",),
        ("flush",),
    ]


def test_main_passes_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", "http://mcp-server:8000/mcp")
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    entry.main()
    assert steps[-3:] == [
        ("connect", "http://mcp-server:8000/mcp"),
        ("listen",),
        ("flush",),
    ]


def test_missing_model_exits_with_message(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.delenv("MCP_HARNESS_MODEL")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "MCP_HARNESS_MODEL is not set" in str(exit_info.value.code)
    assert steps == [("configure", "server-agent"), ("instrument",)]


def test_missing_provider_key_exits_with_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MODEL", "openai:gpt-test")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "OPENAI_API_KEY" in str(exit_info.value.code)
    assert [step[0] for step in steps] == ["configure", "instrument"]


def test_exhausted_retries_exit_non_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    down = down_server()
    steps = record(monkeypatch, down)
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert (
        exit_info.value.code == "could not connect to the MCP server after 3 attempts"
    )
    assert [step[0] for step in steps].count("connect") == 3


def test_script_entry_calls_main(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.delenv("MCP_HARNESS_MODEL")
    found = importlib.util.find_spec(entry.__name__)
    assert found is not None
    assert found.origin is not None
    as_script = importlib.util.spec_from_file_location("__main__", found.origin)
    assert as_script is not None
    assert as_script.loader is not None
    with pytest.raises(SystemExit, match="MCP_HARNESS_MODEL"):
        as_script.loader.exec_module(importlib.util.module_from_spec(as_script))
    assert steps == [("configure", "server-agent"), ("instrument",)]


@pytest.mark.asyncio
@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
async def test_connection_runs_the_listener_on_a_connected_client(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    model = RecordingModel()
    urls: list[str] = []

    @asynccontextmanager
    async def http(url: str) -> AsyncGenerator[InMemoryClient]:
        urls.append(url)
        async with connect_agent(server) as client:
            yield client

    session = Session(partial(http, "http://x:8000/mcp"), attempts=1)

    async def serve() -> None:
        async with session:
            await Listener(session, model.agent()).run()

    with tolerate_unclosed_push_stream():
        running = asyncio.create_task(serve())
        async with connect_agent(server) as client:
            await wait_for_logs(capfire, "subscribed to {event_type}", 1)
            task = await start_task(client, "Serve.")
            final = await ended(task)
        _ = running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
    assert urls == ["http://x:8000/mcp"]
    assert model.prompts == ["Serve."]
    assert outcome_of(final).structured_content == RESULT


def test_sigterm_cancels_listener_and_flushes_after_session_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)

    async def listening(_listener: Listener[ClientTransport]) -> None:
        signal.raise_signal(signal.SIGTERM)
        signal.raise_signal(signal.SIGTERM)
        await asyncio.sleep(0)
        await asyncio.Future()

    monkeypatch.setattr(Listener, "run", listening)
    entry.main()

    assert steps[-1] == ("flush",)


def test_unrelated_listener_cancellation_propagates_after_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = record(monkeypatch)

    async def cancelled(_listener: Listener[ClientTransport]) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(Listener, "run", cancelled)
    with pytest.raises(asyncio.CancelledError):
        entry.main()

    assert steps[-1] == ("flush",)
