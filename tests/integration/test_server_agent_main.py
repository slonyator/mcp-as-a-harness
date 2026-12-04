"""The event agent's entry point."""

import importlib.util
from typing import final

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport

from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.consumer import TaskAgent
from mcp_harness.server_agent.startup import Connection
from tests.conftest import InMemoryClient
from tests.support.unreachable import down_server

type Step = tuple[str, ...]


@final
class Entry:
    """Records each step of the entry point; connects to `server`."""

    def __init__(self, server: FastMCP[None]) -> None:
        self.steps: list[Step] = []
        self.server = server
        self.agents: list[TaskAgent] = []

    def configure(self, service_name: str) -> None:
        self.steps.append(("configure", service_name))

    def instrument_pydantic_ai(self) -> None:
        self.steps.append(("instrument",))

    def http(self, url: str) -> InMemoryClient:
        self.steps.append(("connect", url))
        return Client(FastMCPTransport(self.server))

    async def consume(self, client: InMemoryClient, *, agent: TaskAgent) -> None:
        assert client.is_connected()
        self.agents.append(agent)
        self.steps.append(("consume",))


def record(
    monkeypatch: pytest.MonkeyPatch, server: FastMCP[None] | None = None
) -> list[Step]:
    fakes = Entry(server or create_server())
    monkeypatch.setattr("mcp_harness.telemetry.configure", fakes.configure)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", fakes.instrument_pydantic_ai)
    monkeypatch.setattr(Connection, "http", staticmethod(fakes.http))
    monkeypatch.setattr(Connection, "RETRY_DELAY_SECONDS", 0.0)
    monkeypatch.setattr(entry, "consume", fakes.consume)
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
        ("connect", "http://127.0.0.1:8000/mcp"),
        ("consume",),
    ]


def test_main_passes_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    steps = record(monkeypatch)
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", "http://mcp-server:8000/mcp")
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    entry.main()
    assert steps[-2:] == [("connect", "http://mcp-server:8000/mcp"), ("consume",)]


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
