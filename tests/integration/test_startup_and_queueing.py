"""Tasks the worker misses or reaches too late expire, and the worker goes on."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial
from typing import Final, final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.spans import (
    descends_from,
    error_records,
    finished,
    logs,
    span_context,
)
from tests.support.asgi import EventStream, Served, serving
from tests.support.client import (
    INFO,
    WARN,
    FastPolls,
    ScriptedReview,
    http_health,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.following import FAILED_LOG, post, serving_server
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import RESULT, RecordingModel, event_agent
from tests.support.tasks import CREATED, wait_created

pytestmark = pytest.mark.asyncio
BOUND_SECONDS: Final = 60.0
"""The server's result bound here, a value no other wait in these tests uses."""

EXPIRED: Final = f"no result within {BOUND_SECONDS:g}s"
SUBSCRIBED: Final = "subscribed to {event_type}"
TIMED_OUT: Final = "task timed out {task_id}"
WAIT: Final = "task wait {task_id}"
RECEIVED: Final = "event received {event_type} {task_id}"
EVENT_TASK: Final = "event agent task {task_id}"
REJECTED: Final = "hand-back rejected {task_id}"
SKIPPED: Final = "task skipped {task_id}"
HAND_BACK: Final = "tools/call complete_task"


@final
class Deadlines:
    """Expire the server's result bounds when a test says so.

    This couples the tests to the server implementing its bound with
    `asyncio.timeout` looked up on the module, and to scopes being armed in slot
    order. A server that bounds the wait another way stops the recording, and the
    bounded wait for a scope then fails the test.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        arm = asyncio.timeout
        self._arm = arm
        self._armed: list[asyncio.Timeout] = []
        self._recorded = asyncio.Event()

        def recording(delay: float | None) -> asyncio.Timeout:
            scope = arm(delay)
            if delay == BOUND_SECONDS:
                self._armed.append(scope)
                self._recorded.set()
            return scope

        monkeypatch.setattr(asyncio, "timeout", recording)

    async def expire_oldest(self) -> None:
        """Expire the oldest armed bound whose scope has not expired.

        The scope of a Task that ended normally still counts as live, and
        rescheduling it raises.
        """
        async with self._arm(EVENT_TIMEOUT):
            while not (live := [scope for scope in self._armed if not scope.expired()]):
                self._recorded.clear()
                _ = await self._recorded.wait()
        live[0].reschedule(asyncio.get_running_loop().time())


@asynccontextmanager
async def client_and_server() -> AsyncGenerator[
    tuple[RestartableMcpServer, Served, EventStream]
]:
    """Serve the MCP server and the client app, with `/events` open."""
    server = Instance.create(result_timeout_seconds=BOUND_SECONDS)
    async with serving_server(server.http_app(path="/mcp")) as mcp:
        client = App(
            partial(Session.http, mcp.url, EventsClientExtension()),
            http_health(mcp.url),
            ScriptedReview().model,
            attempts=1,
            sleep=FastPolls(),
        ).build()
        async with serving(client) as served, served.events(graceful=True) as stream:
            yield mcp, served, stream


def failed(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="failed", error=EXPIRED)


def record(capfire: CaptureLogfire, template: str, task_id: str) -> ReadableSpan:
    """The one finished span or log with `template` for `task_id`."""
    [span] = [
        span
        for span in logs(capfire, template)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    return span


def level(span: ReadableSpan) -> int | None:
    number = (span.attributes or {}).get("logfire.level_num")
    assert isinstance(number, int | None)
    return number


def assert_expired(capfire: CaptureLogfire, task_id: str) -> None:
    """The server timed the Task out, and the client's own trace reports it."""
    created = record(capfire, CREATED, task_id)
    timed_out = record(capfire, TIMED_OUT, task_id)
    wait = record(capfire, WAIT, task_id)
    result = record(capfire, FAILED_LOG, task_id)
    assert [level(log) for log in (created, timed_out, result)] == [INFO, WARN, WARN]
    assert timed_out.parent == created.parent
    assert wait.parent is None
    [link] = wait.links
    assert link.context.trace_id == span_context(created).trace_id
    assert descends_from(capfire, result, wait)
    times = [log.start_time or 0 for log in (created, timed_out, result)]
    assert times == sorted(times)


def assert_rejected(capfire: CaptureLogfire, task_id: str) -> None:
    """The worker still ran the expired Task, and the server refused its result."""
    root = record(capfire, EVENT_TASK, task_id)
    rejected = record(capfire, REJECTED, task_id)
    calls = [
        span
        for span in finished(capfire, HAND_BACK)
        if descends_from(capfire, span, root)
    ]
    [client] = [span for span in calls if span.kind is SpanKind.CLIENT]
    [server] = [span for span in calls if span.kind is SpanKind.SERVER]
    [send] = [
        span
        for span in finished(capfire, f"MCP send {HAND_BACK}")
        if descends_from(capfire, span, root)
    ]
    assert root.parent is None
    assert list(root.links) == []
    assert descends_from(capfire, rejected, root)
    assert [level(rejected), level(client), level(server)] == [WARN, WARN, None]
    assert server.parent is not None
    assert server.parent.span_id == span_context(send).span_id


async def test_a_task_submitted_before_the_worker_subscribed_is_never_processed(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    deadlines = Deadlines(monkeypatch)
    model = RecordingModel()
    async with client_and_server() as (mcp, served, stream):
        cold = await post(served, "Cold.")
        await wait_created(capfire, cold)
        async with event_agent(mcp, model.worker()):
            await wait_for_logs(capfire, SUBSCRIBED, 1)
            warm = await post(served, "Warm.")
            first = await stream.next_event()
            waiting = await served.http.get(f"/tasks/{cold}")
            assert (first["event"], first["id"]) == ("task.completed", warm)
            await deadlines.expire_oldest()
            second = await stream.next_event()
            expired = await served.http.get(f"/tasks/{cold}")
            await wait_for_logs(capfire, EVENT_TASK, 1)
    assert Snapshot.model_validate_json(waiting.content) == Snapshot(
        task_id=cold, status="working"
    )
    assert Snapshot.model_validate_json(expired.content) == failed(cold)
    assert (second["event"], second["id"]) == ("task.failed", cold)
    assert Snapshot.model_validate_json(second["data"]) == failed(cold)
    assert Snapshot.model_validate_json(first["data"]) == Snapshot(
        task_id=warm, status="completed", result=RESULT
    )
    assert model.prompts == ["Warm."]
    assert logged_task_ids(capfire, RECEIVED) == [warm]
    assert logged_task_ids(capfire, EVENT_TASK) == [warm]
    assert_expired(capfire, cold)
    assert error_records(capfire) == []


async def test_tasks_that_expire_behind_a_held_worker_fail_and_the_worker_goes_on(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    deadlines = Deadlines(monkeypatch)
    model = RecordingModel()
    gate = asyncio.Event()
    async with (
        client_and_server() as (mcp, served, stream),
        event_agent(mcp, model.worker(gate)),
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 1)
        slow = await post(served, "Slow.")
        await wait_for_logs(capfire, RECEIVED, 1)
        queued = await post(served, "Queued.")
        await wait_created(capfire, queued)
        await deadlines.expire_oldest()
        first = await stream.next_event()
        await deadlines.expire_oldest()
        second = await stream.next_event()
        received_while_held = logged_task_ids(capfire, RECEIVED)
        gate.set()
        await wait_for_logs(capfire, REJECTED, 1)
        await wait_for_logs(capfire, SKIPPED, 1)
        following = await post(served, "Next.")
        third = await stream.next_event()
        await wait_for_logs(capfire, EVENT_TASK, 3)
    assert [(event["event"], event["id"]) for event in (first, second, third)] == [
        ("task.failed", slow),
        ("task.failed", queued),
        ("task.completed", following),
    ]
    assert Snapshot.model_validate_json(first["data"]) == failed(slow)
    assert Snapshot.model_validate_json(second["data"]) == failed(queued)
    assert received_while_held == [slow]
    assert logged_task_ids(capfire, RECEIVED) == [slow, following]
    assert logged_task_ids(capfire, REJECTED) == [slow]
    assert logged_task_ids(capfire, SKIPPED) == [queued]
    [skipped] = logs(capfire, SKIPPED)
    assert (skipped.attributes or {}).get("outcome") == "not_waiting"
    assert model.prompts == ["Slow.", "Next."]
    for task_id in (slow, queued):
        assert_expired(capfire, task_id)
    assert_rejected(capfire, slow)
    assert error_records(capfire) == []
