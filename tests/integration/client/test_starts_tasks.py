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
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from starlette.applications import Starlette

from mcp_harness.client import gateway
from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.tasks import Receipt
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
from tests.spans import error_records, exception_types, finished, is_error, logs
from tests.support.asgi import ASGIApp, Served, serving
from tests.support.client import (
    REPLY,
    WARN,
    FastPolls,
    StartTaskModel,
    instrumentation_undone,
    logged_task_ids,
    request_spans,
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
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

SUBMISSION: Final = TypeAdapter(Receipt)
OPTIONAL_STRINGS: Final = TypeAdapter(dict[str, str | None])
CREATED: Final = "task created {task_id}"
FAILED: Final = "task failed {task_id}"
RESULT_FAILED: Final = "task result failed {task_id}"
BOUND_SECONDS: Final = 0.5
DEADLINE: Final = 0.3
LIST: Final = "tools/list"
CALL: Final = "tools/call"
COMPLETED: Final = "task completed {task_id}"
REPLY_FAILED: Final = "reply failed {task_id}"
SHORTENED: Final = "Summarize the release notes."
SUBMITTED: Final = "Summarize the release notes, and leave out every price."


def app_with(mcp: RestartableMcpServer, model: FunctionModel) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url)
    return App(connect, mcp.url, model, attempts=1, sleep=FastPolls()).build()


def client_app(mcp: RestartableMcpServer, scripted: StartTaskModel) -> FastAPI:
    return app_with(mcp, scripted.model)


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
    both_prompted = asyncio.Barrier(2)

    async def rendezvous(_prompt: str) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await both_prompted.wait()

    scripted = StartTaskModel(rendezvous)
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with serving_server(server.http_app(path="/mcp")) as mcp:
        app = client_app(mcp, scripted)
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(app)
            async with serving(app) as served:
                first, second = await asyncio.gather(
                    served.post_task({"text": "First."}),
                    served.post_task({"text": "Second."}),
                )
    ids = [SUBMISSION.validate_json(r.content).task_id for r in (first, second)]
    assert [first.status_code, second.status_code] == [201, 201]
    assert len(set(ids)) == 2
    assert sorted(scripted.prompts) == ["First.", "Second."]
    assert sorted(logged_task_ids(capfire, CREATED)) == sorted(ids)
    requests = request_spans(capfire, "POST /tasks")
    assert len(requests) == 2
    for request in requests:
        names = descendant_names(capfire, request)
        assert names.count("MCP send server/discover") == 1
        assert names.count(f"MCP send tools/call {PROCESS_TASK}") == 1


async def failing_run(
    capfire: CaptureLogfire, model: RecordingModel, server: FastMCP[None]
) -> tuple[str, Snapshot, Snapshot]:
    """POST a text whose event-agent run fails; return the id, GET body and frame."""
    scripted = StartTaskModel()
    async with (
        serving_server(server.http_app(path="/mcp")) as mcp,
        event_agent(mcp, model.agent()),
        serving(client_app(mcp, scripted)) as served,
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


async def test_an_error_without_a_message_reads_as_its_class_name(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel(fail_on="Will fail.", error=RuntimeError())
    task_id, frame, read = await failing_run(
        capfire, model, Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    )
    expected = Snapshot(task_id=task_id, status="failed", error="RuntimeError")
    assert frame == expected
    assert read == expected


async def test_a_task_nobody_hands_back_fails_at_the_servers_bound(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=BOUND_SECONDS)
    async with (
        serving_server(server.http_app(path="/mcp")) as mcp,
        serving(client_app(mcp, StartTaskModel())) as served,
        served.events(graceful=True) as stream,
    ):
        task_id = await post(served, "Nobody answers.")
        event = await stream.next_event()
        read = await served.http.get(f"/tasks/{task_id}")
    expected = Snapshot(task_id=task_id, status="failed", error="no result within 0.5s")
    assert event["event"] == "task.failed"
    assert Snapshot.model_validate_json(event["data"]) == expected
    assert Snapshot.model_validate_json(read.content) == expected
    assert error_records(capfire) == []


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


def trace_id_of(span: ReadableSpan) -> int:
    context = span.get_span_context()
    assert context is not None
    trace_id = context.trace_id
    assert isinstance(trace_id, int)
    return trace_id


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


def fails_before_any_call(
    _messages: list[ModelMessage], _info: AgentInfo
) -> ModelResponse:
    msg = "model down"
    raise RuntimeError(msg)


def drops_a_clause(messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    if any(message.kind == "response" for message in messages):
        return ModelResponse(parts=[TextPart(REPLY)])
    return tool_calls(PROCESS_TASK, [Payload.process(SHORTENED)])


async def test_a_model_that_drops_a_clause_still_submits_the_whole_text(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    recording = RecordingModel()
    async with (
        serving_server(server.http_app(path="/mcp")) as mcp,
        Session.http(mcp.url, EventsClientExtension()) as subscriber,
        event_agent(mcp, recording.agent()),
        serving(app_with(mcp, FunctionModel(drops_a_clause))) as served,
        served.events(graceful=True) as stream,
    ):
        received = await listen(subscriber, TASK_CREATED)
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        task_id = await post(served, SUBMITTED)
        [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
        event = await stream.next_event()
    assert TaskCreated.parse(occurrence) == TaskCreated(
        task_id=task_id, description=SUBMITTED
    )
    assert recording.prompts == [SUBMITTED]
    assert event["event"] == "task.completed"
    assert logged_task_ids(capfire, CREATED) == [task_id]
    assert logged_task_ids(capfire, COMPLETED) == [task_id]
    assert error_records(capfire) == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_refused_start_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    scripted = StartTaskModel()
    app = Instance.create().http_app(path="/mcp")
    async with started(app, scripted.model, monkeypatch) as (mcp, served):
        await mcp.stop()
        response, _ = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert scripted.prompts == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_handshake_that_never_answers_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    scripted = StartTaskModel()
    app = Instance.create().http_app(path="/mcp")
    async with started(app, scripted.model, monkeypatch) as (mcp, served):
        await mcp.stop()
        await mcp.start(silent_app())
        response, elapsed = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert DEADLINE <= elapsed < EVENT_TIMEOUT
    assert scripted.prompts == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_stalled_discovery_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    scripted = StartTaskModel()
    held, app = holding_app()
    async with started(app, scripted.model, monkeypatch) as (_, served):
        held.hold(LIST)
        response, elapsed = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert DEADLINE <= elapsed < EVENT_TIMEOUT
    assert scripted.prompts == []
    assert finished(capfire, "invoke_agent") == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_an_unacknowledged_submission_gets_503_without_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    held, app = holding_app()
    async with started(app, StartTaskModel().model, monkeypatch) as (_, served):
        held.hold(CALL)
        response, elapsed = await timed_post(served)
    assert_unavailable_without_error(capfire, response)
    assert DEADLINE <= elapsed < EVENT_TIMEOUT
    assert held.seen[CALL] == 1
    assert logs(capfire, CREATED) == []
    assert logs(capfire, WAIT_SPAN) == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_dropped_acknowledgement_gets_503_and_the_task_still_completes(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = ToolFault(
        Instance.create(result_timeout_seconds=EVENT_TIMEOUT).http_app(path="/mcp"),
        Fault.CUT,
        frozenset({PROCESS_TASK}),
    )
    async with (
        started(app, StartTaskModel().model, monkeypatch) as (mcp, served),
        event_agent(mcp, RecordingModel().agent()),
    ):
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


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_slow_model_still_starts_its_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def sleeping(_prompt: str) -> None:
        await asyncio.sleep(3 * DEADLINE)

    app = Instance.create(result_timeout_seconds=EVENT_TIMEOUT).http_app(path="/mcp")
    model = StartTaskModel(sleeping).model
    async with (
        started(app, model, monkeypatch) as (_, served),
        served.events(graceful=True),
    ):
        response, _ = await timed_post(served)
    task_id = SUBMISSION.validate_json(response.content).task_id
    assert response.status_code == 201
    assert logged_task_ids(capfire, CREATED) == [task_id]


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_forced_500_stays_an_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = Instance.create().http_app(path="/mcp")
    model = FunctionModel(fails_before_any_call)
    async with started(app, model, monkeypatch) as (_, served):
        with pytest.raises(RuntimeError, match="model down"):
            _ = await served.post_task({"text": "Fail."})
    [agent] = finished(capfire, "invoke_agent")
    assert is_error(post_request_span(capfire))
    assert is_error(agent)
    assert all(is_error(span) for span in finished(capfire, "chat"))


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_run_whose_starts_are_all_rejected_gets_502(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Refusing())
    app = server.http_app(path="/mcp")
    async with started(app, StartTaskModel().model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    assert response.status_code == 502
    assert (request.attributes or {})["http.status_code"] == 502
    assert logs(capfire, CREATED) == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_another_protocol_error_on_the_start_stays_an_error(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Rejecting(CALL))
    app = server.http_app(path="/mcp")
    async with started(app, StartTaskModel().model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    coded = with_code(capfire, "-32602")
    assert response.status_code == 502
    assert (request.attributes or {})["http.status_code"] == 502
    assert is_error(request)
    assert coded
    assert all(is_error(span) for span in coded)
    assert all(is_error(span) for span in finished(capfire, "execute_tool"))
    assert all(is_error(span) for span in finished(capfire, "invoke_agent"))
    assert logs(capfire, CREATED) == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_protocol_error_on_discovery_gets_502(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    scripted = StartTaskModel()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Rejecting(LIST))
    app = server.http_app(path="/mcp")
    async with started(app, scripted.model, monkeypatch) as (_, served):
        response, _ = await timed_post(served)
    request = post_request_span(capfire)
    coded = with_code(capfire, "-32602")
    assert response.status_code == 502
    assert (request.attributes or {})["http.status_code"] == 502
    assert is_error(request)
    assert coded
    assert all(is_error(span) for span in coded)
    assert scripted.prompts == []
    assert finished(capfire, "invoke_agent") == []
    assert logs(capfire, CREATED) == []


@pytest.mark.usefixtures("pydantic_ai_instrumented", "short_deadline")
async def test_a_model_that_fails_after_the_start_still_gets_201(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    scripted = StartTaskModel(reply_error=RuntimeError("model down"))
    app = Instance.create(result_timeout_seconds=EVENT_TIMEOUT).http_app(path="/mcp")
    async with (
        started(app, scripted.model, monkeypatch) as (mcp, served),
        event_agent(mcp, RecordingModel().agent()),
        served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        response, _ = await timed_post(served)
        event = await stream.next_event()
        task_id = SUBMISSION.validate_json(response.content).task_id
        read = await served.http.get(f"/tasks/{task_id}")
    [warning] = logs(capfire, REPLY_FAILED)
    request = post_request_span(capfire)
    assert response.status_code == 201
    assert OPTIONAL_STRINGS.validate_json(response.content) == {
        "task_id": task_id,
        "reply": None,
    }
    assert (warning.attributes or {})["logfire.level_num"] == WARN
    assert exception_types(warning) == []
    assert trace_id_of(warning) == trace_id_of(request)
    assert (event["event"], event["id"]) == ("task.completed", task_id)
    assert Snapshot.model_validate_json(read.content).status == "completed"
    assert {span.name.split(" ")[0] for span in error_records(capfire)} == {
        "chat",
        "invoke_agent",
    }
