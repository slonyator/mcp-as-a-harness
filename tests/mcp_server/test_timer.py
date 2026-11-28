import asyncio

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    TASK_CREATED,
    TaskCreated,
    create_task_arguments,
    get_task_arguments,
    task_created_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.timer import AUTONOMOUS_DESCRIPTION
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect, listen

pytestmark = pytest.mark.asyncio

_CREATED_LOG = "task created {task_id} source={source}"


def _timer_logs(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == _CREATED_LOG
        and span.attributes is not None
        and span.attributes["source"] == "timer"
    ]


def _task_id(span: ReadableSpan) -> str:
    assert span.attributes is not None
    task_id = span.attributes["task_id"]
    assert isinstance(task_id, str)
    return task_id


async def _wait_for_timer_log(capfire: CaptureLogfire) -> ReadableSpan:
    for _ in range(500):
        logs = _timer_logs(capfire)
        if logs:
            return logs[0]
        await asyncio.sleep(0.01)
    msg = "timer never logged a created task"
    raise AssertionError(msg)


async def _round_trip(client: InMemoryClient) -> None:
    _ = await client.call_tool(CREATE_TASK, create_task_arguments("Sentinel."))


def _record_sleep(
    monkeypatch: pytest.MonkeyPatch, gate: asyncio.Event | None
) -> list[float]:
    real_sleep = asyncio.sleep
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)
        if gate is None:
            await real_sleep(delay)
        else:
            _ = await gate.wait()

    monkeypatch.setattr("mcp_harness.mcp_server.timer.sleep", sleep)
    return delays


async def test_timer_creates_one_task_per_server(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    delays = _record_sleep(monkeypatch, None)
    server = create_server(autonomous_delay_seconds=0)
    async with connect(server) as client:
        log = await _wait_for_timer_log(capfire)
        task = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(_task_id(log)))
        )
    async with connect(server) as client:
        await _round_trip(client)

    assert delays == [0]
    assert len(_timer_logs(capfire)) == 1
    assert task.description == AUTONOMOUS_DESCRIPTION
    assert task.status == "pending"
    assert task.result is None
    assert log.attributes is not None
    assert log.attributes["logfire.msg"] == f"task created {task.task_id} source=timer"


async def test_timer_disabled_by_default(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    delays = _record_sleep(monkeypatch, asyncio.Event())
    async with connect(create_server()) as client:
        await _round_trip(client)
    assert delays == []
    assert _timer_logs(capfire) == []


async def test_timer_waits_for_delay(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    delays = _record_sleep(monkeypatch, asyncio.Event())
    async with connect(create_server(autonomous_delay_seconds=30)) as client:
        await _round_trip(client)
        assert delays == [30]
    assert _timer_logs(capfire) == []


async def test_timer_emits_task_created(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    gate = asyncio.Event()
    delays = _record_sleep(monkeypatch, gate)
    async with connect(create_server(autonomous_delay_seconds=0.5)) as client:
        received = await listen(client, TASK_CREATED)
        gate.set()
        (occurrence,) = await asyncio.wait_for(received, EVENT_TIMEOUT)
        task = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(occurrence.event_id))
        )

    assert delays == [0.5]
    assert task_created_from(occurrence) == TaskCreated(task_id=task.task_id)
    assert task.description == AUTONOMOUS_DESCRIPTION
    assert [_task_id(s) for s in _timer_logs(capfire)] == [task.task_id]
