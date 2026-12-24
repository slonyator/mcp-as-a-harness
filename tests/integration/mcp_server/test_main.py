import importlib.util
import signal
from collections.abc import Iterable
from types import FrameType, TracebackType
from typing import Self, final

import httpx2
import pytest
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from starlette.middleware import Middleware

from mcp_harness.contract import Session, WorkerRole
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server import __main__ as entry
from mcp_harness.mcp_server.deployment import Deployment
from mcp_harness.mcp_server.settings import RESULT_TIMEOUT_ENV
from mcp_harness.telemetry import Outcome, Service
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, logs
from tests.support.http_server import RestartableMcpServer, deployed_app
from tests.support.tasks import (
    RESULT,
    ended,
    hand_back,
    outcome_of,
    start_task,
    wait_created,
)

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


def record(monkeypatch: pytest.MonkeyPatch) -> list[Call]:
    recorded: list[Call] = []

    def configure(service: Service) -> None:
        recorded.append(
            ("configure", service.name, service.distributed_tracing, None, None)
        )

    def run(
        _self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
        host_origin_protection: bool,
        allowed_hosts: list[str],
    ) -> None:
        recorded.append(("run", transport, host, port, path))
        _ = (middleware, host_origin_protection, allowed_hosts)

    def expected_outcomes(outcomes: Iterable[Outcome]) -> Expect:
        return Expect(recorded, outcomes)

    monkeypatch.delenv(RESULT_TIMEOUT_ENV, raising=False)
    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("mcp_harness.telemetry.ExpectedOutcomes", expected_outcomes)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    return recorded


def test_main_configures_telemetry_before_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SERVER_HOST", raising=False)
    calls = record(monkeypatch)
    entry.main()
    assert calls == [
        ("configure", "mcp-server", True, None, None),
        ("expect", entry.EXPECTED_OUTCOMES),
        ("run", "http", "127.0.0.1", 8000, "/mcp"),
    ]


def test_main_serves_the_deployed_layers_bound_to_the_configured_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configured: list[Service] = []
    served: list[tuple[str, list[Middleware]]] = []

    def configure(service: Service) -> None:
        configured.append(service)

    def run(
        _self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
        host_origin_protection: bool,
        allowed_hosts: list[str],
    ) -> None:
        _ = (transport, host, port, host_origin_protection, allowed_hosts)
        served.append((path, middleware))

    monkeypatch.delenv(RESULT_TIMEOUT_ENV, raising=False)
    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    entry.main()
    [service] = configured
    [(path, layers)] = served
    expected = Deployment.middleware(service)
    assert path == Deployment.PATH
    assert [layer.cls for layer in layers] == [layer.cls for layer in expected]
    assert [layer.kwargs for layer in layers] == [layer.kwargs for layer in expected]
    assert [layer.kwargs["service"] for layer in layers if layer.kwargs] == [service]


def test_main_guards_host_and_origin_and_allows_the_configured_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guards: list[tuple[bool, list[str]]] = []

    def run(
        _self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
        host_origin_protection: bool,
        allowed_hosts: list[str],
    ) -> None:
        _ = (transport, host, port, path, middleware)
        guards.append((host_origin_protection, allowed_hosts))

    def configure(service: Service) -> None:
        _ = service

    monkeypatch.setenv("SERVER_ALLOWED_HOSTS", "mcp-server,other")
    monkeypatch.delenv(RESULT_TIMEOUT_ENV, raising=False)
    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    entry.main()
    assert guards == [(True, ["mcp-server", "other"])]


def test_main_reads_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVER_HOST", "10.0.0.5")
    calls = record(monkeypatch)
    entry.main()
    assert calls[-1] == ("run", "http", "10.0.0.5", 8000, "/mcp")


def test_module_runs_main_as_script(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SERVER_HOST", raising=False)
    calls = record(monkeypatch)
    source = importlib.util.find_spec("mcp_harness.mcp_server.__main__")
    assert source is not None
    assert source.origin is not None
    script = importlib.util.spec_from_file_location("__main__", source.origin)
    assert script is not None
    assert script.loader is not None
    script.loader.exec_module(importlib.util.module_from_spec(script))
    assert [call[0] for call in calls] == ["configure", "expect", "run"]


@pytest.mark.parametrize("failure", [None, RuntimeError("the server failed")])
def test_main_serves_with_the_default_interrupt_action_and_restores_the_handler(
    monkeypatch: pytest.MonkeyPatch, failure: RuntimeError | None
) -> None:
    _ = record(monkeypatch)
    serving: list[bool] = []

    def run(
        _self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
        host_origin_protection: bool,
        allowed_hosts: list[str],
    ) -> None:
        _ = (transport, host, port, path, middleware)
        _ = (host_origin_protection, allowed_hosts)
        serving.append(signal.getsignal(signal.SIGINT) is signal.SIG_DFL)
        if failure is not None:
            raise failure

    def interrupted(_signum: int, _frame: FrameType | None) -> None:
        """Stand in for the handler of the process that calls the entry point."""

    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    raised: RuntimeError | None = None
    previous = signal.signal(signal.SIGINT, interrupted)
    try:
        entry.main()
    except RuntimeError as error:
        raised = error
    finally:
        left = signal.signal(signal.SIGINT, previous)
    assert serving == [True]
    assert raised is failure
    assert left is interrupted


def record_timeout(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    timeouts: list[float] = []

    real_create = Instance.create

    def create(*, result_timeout_seconds: float) -> FastMCP[None]:
        timeouts.append(result_timeout_seconds)
        return real_create(result_timeout_seconds=result_timeout_seconds)

    monkeypatch.setattr(Instance, "create", staticmethod(create))
    return timeouts


def test_main_passes_the_result_timeout(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    calls = record(monkeypatch)
    timeouts = record_timeout(monkeypatch)
    monkeypatch.setenv("SERVER_HOST", "10.0.0.7")
    monkeypatch.setenv(RESULT_TIMEOUT_ENV, "2.5")
    entry.main()
    [started] = logs(capfire, "MCP server starting")
    attributes = started.attributes or {}
    assert timeouts == [2.5]
    assert [call[0] for call in calls] == ["configure", "expect", "run"]
    assert [
        attributes.get(name)
        for name in ("host", "port", "result_timeout_seconds", "logfire.level_num")
    ] == ["10.0.0.7", 8000, 2.5, 9]


def test_main_exits_on_an_invalid_result_timeout_before_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = record(monkeypatch)
    monkeypatch.setenv(RESULT_TIMEOUT_ENV, "abc")
    with pytest.raises(SystemExit) as exited:
        entry.main()
    assert isinstance(exited.value.code, str)
    assert "RESULT_TIMEOUT_SECONDS" in exited.value.code
    assert calls == [("configure", "mcp-server", True, None, None)]


def lifecycle(capfire: CaptureLogfire) -> list[tuple[str, str]]:
    """The created and completed logs in the order they were written."""
    records = [
        *logs(capfire, "task created {task_id}"),
        *logs(capfire, "task completed {task_id}"),
    ]
    records.sort(key=lambda record: record.start_time or 0)
    return [
        (record.name, str((record.attributes or {})["task_id"])) for record in records
    ]


@pytest.mark.asyncio
async def test_a_health_probe_is_answered_while_a_task_waits(
    capfire: CaptureLogfire,
) -> None:
    app = deployed_app()
    mcp = RestartableMcpServer()
    await mcp.start(app)
    try:
        async with (
            Session.http(mcp.url, WorkerRole()) as client,
            httpx2.AsyncClient(timeout=EVENT_TIMEOUT) as http,
        ):
            task = await start_task(client)
            await wait_created(capfire, task.task_id)
            probe = await http.get(mcp.url.removesuffix("/mcp") + "/health")
            accepted = await hand_back(client, task.task_id)
            final = await ended(task)
    finally:
        await mcp.stop()

    names = [span.name for span in capfire.exporter.exported_spans]
    assert probe.status_code == httpx2.codes.OK
    assert probe.headers["content-type"] == "application/json"
    assert probe.content == b'{"status":"ok"}'
    assert accepted.is_error is False
    assert final.status == "completed"
    assert outcome_of(final).structured_content == RESULT
    assert lifecycle(capfire) == [
        ("task created {task_id}", task.task_id),
        ("task completed {task_id}", task.task_id),
    ]
    assert [name for name in names if "health" in name] == []
    assert error_records(capfire) == []
