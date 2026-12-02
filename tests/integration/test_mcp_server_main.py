import importlib.util

import pytest
from fastmcp import FastMCP

from mcp_harness.mcp_server import __main__ as entry
from mcp_harness.mcp_server import create_server as real_create_server
from mcp_harness.mcp_server.timer import AUTONOMOUS_DELAY_ENV

type Call = tuple[str, str, str | None, int | None, str | None]


def record(monkeypatch: pytest.MonkeyPatch) -> list[Call]:
    recorded: list[Call] = []

    def configure(service_name: str) -> None:
        recorded.append(("configure", service_name, None, None, None))

    def run(
        _self: FastMCP[None], transport: str, *, host: str, port: int, path: str
    ) -> None:
        recorded.append(("run", transport, host, port, path))

    monkeypatch.delenv(AUTONOMOUS_DELAY_ENV, raising=False)
    monkeypatch.setattr("mcp_harness.telemetry.configure", configure)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    return recorded


def test_main_configures_telemetry_before_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MCP_HARNESS_HOST", raising=False)
    calls = record(monkeypatch)
    entry.main()
    assert calls == [
        ("configure", "mcp-server", None, None, None),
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
    assert [call[0] for call in calls] == ["configure", "run"]


def record_delay(monkeypatch: pytest.MonkeyPatch) -> list[float | None]:
    delays: list[float | None] = []

    def create_server(
        *, autonomous_delay_seconds: float | None = None
    ) -> FastMCP[None]:
        delays.append(autonomous_delay_seconds)
        return real_create_server()

    monkeypatch.setattr("mcp_harness.mcp_server.__main__.create_server", create_server)
    return delays


@pytest.mark.parametrize(
    ("raw", "expected"), [(None, 30.0), ("", 30.0), ("0", 0.0), (" 2.5 ", 2.5)]
)
def test_main_passes_autonomous_delay(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: float
) -> None:
    calls = record(monkeypatch)
    delays = record_delay(monkeypatch)
    if raw is not None:
        monkeypatch.setenv(AUTONOMOUS_DELAY_ENV, raw)
    entry.main()
    assert delays == [expected]
    assert [call[0] for call in calls] == ["configure", "run"]


@pytest.mark.parametrize("raw", ["-1", "abc", "nan", "inf"])
def test_main_rejects_invalid_delay_before_serving(
    monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    calls = record(monkeypatch)
    monkeypatch.setenv(AUTONOMOUS_DELAY_ENV, raw)
    with pytest.raises(SystemExit) as raised:
        entry.main()
    assert AUTONOMOUS_DELAY_ENV in str(raised.value)
    assert repr(raw) in str(raised.value)
    assert calls == [("configure", "mcp-server", None, None, None)]
