"""The client agent starts one MCP Task per POST and follows it, over HTTP.

The MCP server is real: Streamable HTTP on a loopback port. Only the models and
the pause between polls are fake.
"""

import asyncio
import functools
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import httpx2
import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import TypeAdapter
from pydantic_ai.models.function import FunctionModel
from starlette.applications import Starlette

from mcp_harness.client import gateway
from mcp_harness.client.agent import REQUEST_LIMIT
from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.routes import Receipt
from mcp_harness.contract import (
    PROCESS_TASK,
    TASK_CREATED,
    Payload,
    Session,
    TaskCreated,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, listen
from tests.integration.client.responses import WAIT_SPAN, assert_unavailable
from tests.spans import (
    descends_from,
    error_records,
    exception_types,
    finished,
    is_error,
    logs,
)
from tests.support.asgi import ASGIApp, Served, serving
from tests.support.client import (
    WARN,
    FastPolls,
    ScriptedStart,
    calls_sharing_an_id,
    http_health,
    instrumentation_undone,
    logged_task_ids,
    nested,
    raw_tool_call,
    request_spans,
    text_reply,
    tool_calls,
    wait_for_logs,
)
from tests.support.following import post, serving_server
from tests.support.http_server import RestartableMcpServer, holding_app
from tests.support.server_agent import RecordingModel, event_agent
from tests.support.unreachable import (
    Fault,
    Refusing,
    Rejecting,
    ToolFault,
    silent_app,
)

pytestmark = [
    pytest.mark.asyncio,
]

STRINGS: Final = TypeAdapter(dict[str, str])
SUBMISSION: Final = TypeAdapter(Receipt)
CREATED: Final = "task created {task_id}"
FAILED: Final = "task failed {task_id}"
RESULT_FAILED: Final = "task result failed {task_id}"
DEADLINE: Final = 0.3
LIST: Final = "tools/list"
CALL: Final = "tools/call"
COMPLETED: Final = "task completed {task_id}"


def app_with(mcp: RestartableMcpServer, model: FunctionModel) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url, EventsClientExtension())
    return App(
        connect, http_health(mcp.url), model, attempts=1, sleep=FastPolls()
    ).build()


def client_app(mcp: RestartableMcpServer) -> FastAPI:
    return app_with(mcp, ScriptedStart().model)


@pytest.fixture(name="pydantic_ai_instrumented")
def instrument_pydantic_ai(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn on the Pydantic AI instrumentation the entry points turn on."""
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()


def span_id_of(span: ReadableSpan) -> int:
    context = span.get_span_context()
    assert context is not None
    span_id = context.span_id
    assert isinstance(span_id, int)
    return span_id


def descendant_names(capfire: CaptureLogfire, root: ReadableSpan) -> list[str]:
    """The names of the finished spans below `root`, however deep."""
    spans = [
        span
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]
    below = {span_id_of(root)}
    grew = True
    while grew:
        grew = False
        for span in spans:
            if (
                span.parent is not None
                and span.parent.span_id in below
                and span_id_of(span) not in below
            ):
                below.add(span_id_of(span))
                grew = True
    return [span.name for span in spans if span_id_of(span) in below]


async def test_overlapping_posts_start_their_own_tasks(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    held, app = holding_app()
    held.hold(CALL, count=1)
    async with (
        serving_server(app) as mcp,
        Session.http(mcp.url, EventsClientExtension()) as subscriber,
    ):
        client = client_app(mcp)
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(client)
            async with serving(client) as served:
                received = await listen(subscriber, TASK_CREATED, count=2)
                try:
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        blocked = asyncio.create_task(
                            served.post_task({"text": "First."})
                        )
                        _ = await held.held.wait()
                        second = await served.post_task({"text": "Second."})
                        first_pending = not blocked.done()
                finally:
                    held.release()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    first = await blocked
                    occurrences = await received
    ids = {
        "First.": SUBMISSION.validate_json(first.content).task_id,
        "Second.": SUBMISSION.validate_json(second.content).task_id,
    }
    created = {
        parsed.description: parsed.task_id
        for parsed in map(TaskCreated.parse, occurrences)
    }
    assert first_pending
    assert [first.status_code, second.status_code] == [201, 201]
    assert len(set(ids.values())) == 2
    assert created == ids
    assert sorted(logged_task_ids(capfire, CREATED)) == sorted(ids.values())
    requests = request_spans(capfire, "POST /tasks")
    assert len(requests) == 2
    for request in requests:
        names = descendant_names(capfire, request)
        assert names.count("MCP send server/discover") == 0
        assert names.count(f"MCP send tools/call {PROCESS_TASK}") == 1


async def failing_run(
    capfire: CaptureLogfire, model: RecordingModel, server: FastMCP[None]
) -> tuple[str, Snapshot, Snapshot]:
    """POST a text whose event-agent run fails; return the id, GET body and frame."""
    async with (
        serving_server(server.http_app(path="/mcp")) as mcp,
        event_agent(mcp, model.worker()),
        serving(client_app(mcp)) as served,
        served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        task_id = await post(served, "Will fail.")
        event = await stream.next_event()
        read = await served.http.get(f"/tasks/{task_id}")
    assert event["event"] == "task.failed"
    assert event["id"] == task_id
    return (
        task_id,
        Snapshot.model_validate_json(event["data"]),
        Snapshot.model_validate_json(read.content),
    )


@pytest.mark.usefixtures("pydantic_ai_instrumented")
async def test_a_failed_event_agent_run_is_followed_to_its_failure(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel(
        fail_on="Will fail.", error=RuntimeError("model unavailable")
    )
    task_id, frame, read = await failing_run(
        capfire,
        model,
        Instance.create(result_timeout_seconds=EVENT_TIMEOUT),
    )
    expected = Snapshot(task_id=task_id, status="failed", error="model unavailable")
    [failed] = error_records(capfire)
    assert frame == expected
    assert read == expected
    assert (failed.attributes or {}).get("logfire.msg_template") == FAILED
    [reported] = logs(capfire, RESULT_FAILED)
    assert (reported.attributes or {}).get("logfire.level_num") == WARN


@pytest.fixture(name="short_deadline")
def shorten_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)


@asynccontextmanager
async def started(
    app: Starlette | ASGIApp, model: FunctionModel, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[tuple[RestartableMcpServer, Served]]:
    """Serve `app` over HTTP and the client app on `model`, requests traced."""
    client: FastAPI | None = None
    async with serving_server(app) as mcp:
        client = app_with(mcp, model)
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(client)
            async with serving(client) as served:
                yield mcp, served


def post_request_span(capfire: CaptureLogfire) -> ReadableSpan:
    [request] = request_spans(capfire, "POST /tasks")
    return request


def assert_unavailable_without_error(
    capfire: CaptureLogfire, response: httpx2.Response
) -> None:
    request = post_request_span(capfire)
    assert_unavailable(response)
    assert (request.attributes or {})["http.status_code"] == 503
    assert (request.attributes or {})["logfire.level_num"] == WARN
    assert exception_types(request) == []
    assert error_records(capfire) == []


async def timed_post(served: Served) -> tuple[httpx2.Response, float]:
    started_at = time.monotonic()
    async with asyncio.timeout(EVENT_TIMEOUT):
        response = await served.post_task({"text": "Start."})
    return response, time.monotonic() - started_at


def with_code(capfire: CaptureLogfire, code: str) -> list[ReadableSpan]:
    return [
        span
        for span in finished(capfire, "")
        if (span.attributes or {}).get("rpc.response.status_code") == code
    ]


@pytest.mark.usefixtures("short_deadline")
async def test_a_refused_start_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = Instance.create().http_app(path="/mcp")
    async with started(app, ScriptedStart().model, monkeypatch) as (mcp, served):
        await mcp.stop()
        response, _ = await timed_post(served)
    assert_unavailable_without_error(capfire, response)


@pytest.mark.usefixtures("short_deadline")
async def test_a_server_that_never_answers_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = Instance.create().http_app(path="/mcp")
    async with started(app, ScriptedStart().model, monkeypatch) as (mcp, served):
        await mcp.stop()
        await mcp.start(silent_app())
        response, elapsed = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert DEADLINE <= elapsed < EVENT_TIMEOUT


@pytest.mark.usefixtures("short_deadline")
async def test_an_unacknowledged_submission_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    held, app = holding_app()
    async with started(app, ScriptedStart().model, monkeypatch) as (_, served):
        held.hold(CALL)
        response, elapsed = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert DEADLINE <= elapsed < EVENT_TIMEOUT
    assert held.seen[CALL] == 1
    assert logs(capfire, CREATED) == []
    assert logs(capfire, WAIT_SPAN) == []


@pytest.mark.usefixtures("short_deadline")
async def test_a_dropped_acknowledgement_gets_503_and_the_task_still_completes(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = ToolFault(
        Instance.create(result_timeout_seconds=EVENT_TIMEOUT).http_app(path="/mcp"),
        Fault.CUT,
        frozenset({PROCESS_TASK}),
    )
    async with (
        started(app, ScriptedStart().model, monkeypatch) as (mcp, served),
        event_agent(mcp, RecordingModel().worker()),
    ):
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        response, _ = await timed_post(served)
        await wait_for_logs(capfire, COMPLETED, 1)
        [task_id] = logged_task_ids(capfire, CREATED)
        read = await served.http.get(f"/tasks/{task_id}")
    assert_unavailable_without_error(capfire, response)
    assert read.status_code == 404
    assert logged_task_ids(capfire, COMPLETED) == [task_id]
    assert logs(capfire, WAIT_SPAN) == []
    assert [
        span
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("mcp.method.name") == "tasks/get"
    ] == []


@pytest.mark.usefixtures("short_deadline")
async def test_a_refused_start_gets_502_after_one_call(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    refusing = Refusing()
    server.add_middleware(refusing)
    app = server.http_app(path="/mcp")
    async with started(app, ScriptedStart().model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    [refused] = logs(capfire, "start refused")
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The server answered the start with an error"
    }
    assert (request.attributes or {})["http.status_code"] == 502
    assert is_error(request)
    assert exception_types(request) == ["fastapi.exceptions.HTTPException"]
    assert (refused.attributes or {}).get("logfire.level_num") == WARN
    assert exception_types(refused) == []
    assert refusing.refused == 1
    assert descends_from(capfire, refused, request)
    assert logs(capfire, CREATED) == []


@pytest.mark.usefixtures("short_deadline")
async def test_another_protocol_error_on_the_start_stays_an_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Rejecting(CALL))
    app = server.http_app(path="/mcp")
    async with started(app, ScriptedStart().model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    coded = with_code(capfire, "-32602")
    assert response.status_code == 502
    assert (request.attributes or {})["http.status_code"] == 502
    assert is_error(request)
    assert coded
    assert all(is_error(span) for span in coded)
    assert logs(capfire, CREATED) == []


@pytest.mark.usefixtures("short_deadline")
async def test_a_rejected_tool_listing_gets_502_and_starts_no_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Rejecting("tools/list"))
    app = server.http_app(path="/mcp")
    scripted = ScriptedStart()
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    [refused] = logs(capfire, "start refused")
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The server answered the start with an error"
    }
    assert (request.attributes or {})["http.status_code"] == 502
    assert (refused.attributes or {}).get("logfire.level_num") == WARN
    assert descends_from(capfire, refused, request)
    assert scripted.prompts == []
    assert logs(capfire, CREATED) == []


@pytest.mark.parametrize("changed", ["Other text.", " "], ids=repr)
async def test_a_start_with_another_text_gets_502_and_starts_no_task(
    changed: str, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    scripted = ScriptedStart(
        [
            tool_calls(PROCESS_TASK, [Payload.process(changed)]),
            text_reply("Done."),
        ]
    )
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert len(scripted.prompts) == 1 + 1
    assert logs(capfire, CREATED) == []


async def test_a_model_that_keeps_changing_the_text_gets_502_within_the_request_limit(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    changed = tool_calls(PROCESS_TASK, [Payload.process("Other text.")])
    scripted = ScriptedStart([changed] * (REQUEST_LIMIT + 1))
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert len(scripted.prompts) == REQUEST_LIMIT
    assert logs(capfire, CREATED) == []


async def test_a_refused_start_that_shares_its_id_with_another_call_gets_502(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    shared = calls_sharing_an_id(
        (PROCESS_TASK, Payload.process("Other text.")),
        ("unlisted_tool", {}),
    )
    async with started(app, ScriptedStart([shared]).model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert logs(capfire, CREATED) == []


async def test_a_start_whose_arguments_cannot_be_read_gets_502_and_starts_no_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    nested = raw_tool_call(PROCESS_TASK, "[" * 200 + "]" * 200)
    scripted = ScriptedStart([nested, text_reply("Done.")])
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert logs(capfire, CREATED) == []


async def test_a_start_whose_decoded_arguments_cannot_be_read_gets_502(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    deep = tool_calls(PROCESS_TASK, [{"description": nested(255)}])
    scripted = ScriptedStart([deep, text_reply("Done.")])
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert logs(capfire, CREATED) == []


async def test_a_start_whose_arguments_are_no_object_gets_502_and_starts_no_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    scripted = ScriptedStart(
        [
            raw_tool_call(PROCESS_TASK, "[]"),
            text_reply("Done."),
        ]
    )
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert logs(capfire, CREATED) == []


async def test_a_start_whose_arguments_are_null_gets_502_and_starts_no_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    app = server.http_app(path="/mcp")
    scripted = ScriptedStart([raw_tool_call(PROCESS_TASK, "null")])
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The client agent started no Task"
    }
    assert logs(capfire, CREATED) == []
