import importlib.util
from collections.abc import Callable

import pytest
from fastapi import FastAPI

from mcp_harness.client_agent import __main__ as entry

type Call = tuple[object, ...]

MODEL = "openai:gpt-test"
VARIABLES = (
    "MCP_HARNESS_MCP_URL",
    "MCP_HARNESS_CONNECT_ATTEMPTS",
    "MCP_HARNESS_CLIENT_HOST",
    "MCP_HARNESS_CLIENT_PORT",
)


def _record_app(monkeypatch: pytest.MonkeyPatch, calls: list[Call]) -> None:
    """Replace the app factory and the server, recording how they are used."""
    app = FastAPI()

    def create_app(
        connect: Callable[[], object], server: str, model: str, *, attempts: int
    ) -> FastAPI:
        calls.append(("create", connect(), server, model, attempts))
        return app

    def instrument_fastapi(target: FastAPI) -> None:
        assert target is app
        calls.append(("instrument fastapi",))

    def run(
        target: FastAPI, *, host: str, port: int, timeout_graceful_shutdown: int
    ) -> None:
        assert target is app
        calls.append(("run", host, port, timeout_graceful_shutdown))

    monkeypatch.setattr("mcp_harness.client_agent.api.create_app", create_app)
    monkeypatch.setattr("logfire.instrument_fastapi", instrument_fastapi)
    monkeypatch.setattr("uvicorn.run", run)


def _record(monkeypatch: pytest.MonkeyPatch) -> list[Call]:
    calls: list[Call] = []
    _record_app(monkeypatch, calls)

    def configure(service_name: str) -> None:
        calls.append(("configure", service_name))

    def instrument_pydantic_ai() -> None:
        calls.append(("instrument pydantic-ai",))

    def open_client(url: str) -> str:
        return f"client for {url}"

    monkeypatch.setattr("mcp_harness.telemetry.configure", configure)
    monkeypatch.setattr("logfire.instrument_pydantic_ai", instrument_pydantic_ai)
    monkeypatch.setattr("mcp_harness.client_agent.connection.open_client", open_client)
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return calls


def test_main_serves_the_instrumented_app_with_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    calls = _record(monkeypatch)
    entry.main()
    url = "http://127.0.0.1:8000/mcp"
    assert calls == [
        ("configure", "client-agent"),
        ("instrument pydantic-ai",),
        ("create", f"client for {url}", url, MODEL, 20),
        ("instrument fastapi",),
        ("run", "127.0.0.1", 8001, 5),
    ]


def test_main_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    calls = _record(monkeypatch)
    url = "http://mcp-server:8000/mcp"
    monkeypatch.setenv("MCP_HARNESS_MCP_URL", url)
    monkeypatch.setenv("MCP_HARNESS_CONNECT_ATTEMPTS", "3")
    monkeypatch.setenv("MCP_HARNESS_CLIENT_HOST", "::1")
    monkeypatch.setenv("MCP_HARNESS_CLIENT_PORT", "9000")
    entry.main()
    assert ("create", f"client for {url}", url, MODEL, 3) in calls
    assert calls[-1] == ("run", "::1", 9000, 5)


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
    assert [call[0] for call in calls] == ["configure", "instrument pydantic-ai"]


def test_main_module_entry_point(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HARNESS_MODEL", MODEL)
    calls = _record(monkeypatch)
    spec = importlib.util.spec_from_file_location("__main__", entry.__file__)
    assert spec is not None
    assert spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert calls[-1] == ("run", "127.0.0.1", 8001, 5)
