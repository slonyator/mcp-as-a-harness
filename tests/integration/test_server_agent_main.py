"""The event agent's entry point."""

import asyncio
import importlib.util
from typing import final

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.contract import CREATE_TASK, TASK_COMPLETED, create_task_arguments
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.startup import ConnectionFailedError
from mcp_harness.server_agent.tasks import Agent
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.support.client import wait_for_logs
from tests.support.server_agent import RecordingModel, connect_agent

type Step = tuple[str, ...]


@final
class Entry:
    """Typed fakes for the entry point's collaborators, recording each step."""

    def __init__(self, failure: Exception | None) -> None:
        self.steps: list[Step] = []
        self.agents: list[Agent] = []
        self.failure = failure

    def configure(self, service_name: str) -> None:
        self.steps.append(("configure", service_name))

    def instrument_pydantic_ai(self) -> None:
        self.steps.append(("instrument",))

    async def serve(self, url: str, agent: Agent, attempts: int) -> None:
        self.agents.append(agent)
        self.steps.append(("serve", url, str(attempts)))
        if self.failure is not None:
            raise self.failure


def record(
    monkeypatch: pytest.MonkeyPatch, failure: Exception | None = None
) -> list[Step]:
    fakes = Entry(failure)
    monkeypatch.setattr("mcp_harness.telemetry.configure", fakes.configure)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", fakes.instrument_pydantic_ai)
    monkeypatch.setattr(entry, "serve", fakes.serve)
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
        ("serve", "http://127.0.0.1:8000/mcp", "20"),
    ]


def test_main_passes_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", "http://mcp-server:8000/mcp")
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    entry.main()
    assert steps[-1] == ("serve", "http://mcp-server:8000/mcp", "3")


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
    failure = ConnectionFailedError("could not connect after 3 attempts")
    _ = record(monkeypatch, failure)
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert exit_info.value.code == "could not connect after 3 attempts"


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


def test_http_client_targets_url() -> None:
    client = entry.http_client("http://mcp-server:8000/mcp")
    assert client.transport.url == "http://mcp-server:8000/mcp"
    assert not client.is_connected()


@pytest.mark.asyncio
@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
async def test_serve_listens_on_a_connected_client(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    server = create_server()
    model = RecordingModel()
    urls: list[str] = []

    def http_client(url: str) -> InMemoryClient:
        urls.append(url)
        return connect_client(server)

    monkeypatch.setattr(entry, "http_client", http_client)
    with tolerate_unclosed_push_stream():
        serving = asyncio.create_task(
            entry.serve("http://x:8000/mcp", model.agent(), 1)
        )
        async with connect_agent(server) as client:
            await wait_for_logs(capfire, "subscribed to {event_type}", 1)
            completed = await listen(client, TASK_COMPLETED)
            _ = await client.call_tool(CREATE_TASK, create_task_arguments("Serve."))
            [done] = await asyncio.wait_for(completed, EVENT_TIMEOUT)
        _ = serving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await serving
    assert urls == ["http://x:8000/mcp"]
    assert model.prompts == ["Serve."]
    assert done.event_id


def connect_client(server: FastMCP[None]) -> InMemoryClient:
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    return Client(FastMCPTransport(server), extensions=extensions)
