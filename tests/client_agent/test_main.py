import importlib.util
from collections.abc import Callable

import pytest

from mcp_harness.client_agent import __main__ as entry
from mcp_harness.client_agent.connection import ConnectionFailedError

type Call = tuple[str, ...]

MODEL = "openai:gpt-test"


def _record(monkeypatch: pytest.MonkeyPatch) -> list[Call]:
    calls: list[Call] = []

    def configure(service_name: str) -> None:
        calls.append(("configure", service_name))

    def instrument_pydantic_ai() -> None:
        calls.append(("instrument",))

    def open_client(url: str) -> str:
        calls.append(("open", url))
        return url

    async def serve(
        connect: Callable[[], object], server: str, model: str, *, attempts: int
    ) -> None:
        _ = connect()
        calls.append(("serve", server, model, str(attempts)))

    monkeypatch.setattr("mcp_harness.telemetry.configure", configure)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", instrument_pydantic_ai)
    monkeypatch.setattr("mcp_harness.client_agent.connection.open_client", open_client)
    monkeypatch.setattr("mcp_harness.client_agent.cli.serve", serve)
    return calls


def test_main_configures_telemetry_then_instruments_then_connects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    monkeypatch.delenv("MCP_HARNESS_MCP_URL", raising=False)
    monkeypatch.delenv("MCP_HARNESS_CONNECT_ATTEMPTS", raising=False)
    calls = _record(monkeypatch)
    entry.main()
    assert calls == [
        ("configure", "client-agent"),
        ("instrument",),
        ("open", "http://127.0.0.1:8000/mcp"),
        ("serve", "http://127.0.0.1:8000/mcp", MODEL, "20"),
    ]


def test_main_reads_url_and_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", "http://mcp-server:8000/mcp")
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    calls = _record(monkeypatch)
    entry.main()
    assert calls[-2:] == [
        ("open", "http://mcp-server:8000/mcp"),
        ("serve", "http://mcp-server:8000/mcp", MODEL, "3"),
    ]


@pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
def test_main_exits_when_model_missing(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("MCP_HARNESS_MODEL", raising=False)
    else:
        monkeypatch.setenv("MCP_HARNESS_MODEL", value)
    calls = _record(monkeypatch)
    with pytest.raises(SystemExit) as exited:
        entry.main()
    assert isinstance(exited.value.code, str)
    assert "MCP_HARNESS_MODEL" in exited.value.code
    assert [call[0] for call in calls] == ["configure", "instrument"]


def test_main_exits_non_zero_when_server_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    _ = _record(monkeypatch)

    async def unreachable(
        _connect: object, _server: str, _model: str, *, attempts: int
    ) -> None:
        msg = f"MCP server unreachable after {attempts} attempts"
        raise ConnectionFailedError(msg)

    monkeypatch.setattr("mcp_harness.client_agent.cli.serve", unreachable)
    with pytest.raises(SystemExit) as exited:
        entry.main()
    assert exited.value.code == "MCP server unreachable after 3 attempts"


def test_main_module_entry_point(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    calls = _record(monkeypatch)
    spec = importlib.util.spec_from_file_location("__main__", entry.__file__)
    assert spec is not None
    assert spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert [call[0] for call in calls] == ["configure", "instrument", "open", "serve"]
