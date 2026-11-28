"""The event agent's entry point."""

import importlib.util
from typing import final

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from pydantic_ai.models.function import FunctionModel

from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.connection import ConnectionFailedError
from mcp_harness.server_agent.processing import TaskAgent, build_agent
from tests.conftest import InMemoryClient
from tests.server_agent.helpers import RESULT, RecordingModel

type Step = tuple[str, ...]


@final
class _Entry:
    """Typed fakes for the entry point's collaborators, recording each step."""

    def __init__(self, failure: Exception | None) -> None:
        self.steps: list[Step] = []
        self.agents: list[TaskAgent] = []
        self.failure = failure

    def configure(self, service_name: str) -> None:
        self.steps.append(("configure", service_name))

    def instrument_pydantic_ai(self) -> None:
        self.steps.append(("instrument",))

    async def serve(self, url: str, agent: TaskAgent, attempts: int) -> None:
        self.agents.append(agent)
        self.steps.append(("serve", url, str(attempts)))
        if self.failure is not None:
            raise self.failure


def _record(
    monkeypatch: pytest.MonkeyPatch, failure: Exception | None = None
) -> list[Step]:
    fakes = _Entry(failure)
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
    steps = _record(monkeypatch)
    entry.main()
    assert steps == [
        ("configure", "server-agent"),
        ("instrument",),
        ("serve", "http://127.0.0.1:8000/mcp", "20"),
    ]


def test_main_passes_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = _record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", "http://mcp-server:8000/mcp")
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    entry.main()
    assert steps[-1] == ("serve", "http://mcp-server:8000/mcp", "3")


def test_missing_model_exits_with_message(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = _record(monkeypatch)
    monkeypatch.delenv("MCP_HARNESS_MODEL")
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "MCP_HARNESS_MODEL is not set" in str(exit_info.value.code)
    assert steps == [("configure", "server-agent"), ("instrument",)]


def test_missing_provider_key_exits_with_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = _record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MODEL", "openai:gpt-test")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert "OPENAI_API_KEY" in str(exit_info.value.code)
    assert [step[0] for step in steps] == ["configure", "instrument"]


def test_exhausted_retries_exit_non_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = ConnectionFailedError("could not connect after 3 attempts")
    _ = _record(monkeypatch, failure)
    with pytest.raises(SystemExit) as exit_info:
        entry.main()
    assert exit_info.value.code == "could not connect after 3 attempts"


def test_script_entry_calls_main(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = _record(monkeypatch)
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
async def test_serve_consumes_on_connected_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    urls: list[str] = []
    consumed: list[tuple[InMemoryClient, TaskAgent]] = []
    agent = build_agent("test")

    async def consume(client: InMemoryClient, task_agent: TaskAgent) -> None:
        assert client.is_connected()
        consumed.append((client, task_agent))

    def http_client(url: str) -> InMemoryClient:
        urls.append(url)
        return connect_client()

    monkeypatch.setattr(entry, "http_client", http_client)
    monkeypatch.setattr(entry, "consume", consume)
    await entry.serve("http://x:8000/mcp", agent, 1)
    assert urls == ["http://x:8000/mcp"]
    assert [pair[1] for pair in consumed] == [agent]


def connect_client() -> InMemoryClient:
    return Client(FastMCPTransport(create_server()))


@pytest.mark.asyncio
async def test_build_agent_validates_task_result_output() -> None:
    agent = build_agent("test")
    recorder = RecordingModel()
    with agent.override(model=FunctionModel(recorder)):
        run = await agent.run("Text.", instructions="Summarize.")
    assert run.output == RESULT
    assert recorder.instructions == ["Summarize."]
