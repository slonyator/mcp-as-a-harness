"""The client agent starts one MCP Task per POST and follows it, over HTTP.

The MCP server is real: Streamable HTTP on a loopback port. Only the models and
the pause between polls are fake.
"""

import asyncio
import functools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final, final, override

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from logfire.testing import CaptureLogfire
from mcp_types import CallToolRequestParams
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import TypeAdapter

from mcp_harness import telemetry
from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.tasks import Receipt
from mcp_harness.contract import PROCESS_TASK, Session
from mcp_harness.mcp_server import __main__ as server_entry
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as agent_entry
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
from tests.support.asgi import Served, serving
from tests.support.client import (
    WARN,
    FastPolls,
    StartTaskModel,
    instrumentation_undone,
    logged_task_ids,
    request_spans,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import RecordingModel, event_agent

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

SUBMISSION: Final = TypeAdapter(Receipt)
CREATED: Final = "task created {task_id}"
WAIT: Final = "task wait {task_id}"
FAILED: Final = "task failed {task_id}"
RESULT_FAILED: Final = "task result failed {task_id}"
ALREADY: Final = "a task was already started"
BOUND_SECONDS: Final = 0.5


@final
class HoldToolCalls(Middleware):
    """Server middleware that holds every tool call until `gate` is set."""

    def __init__(self) -> None:
        self.seen = asyncio.Event()
        self.gate = asyncio.Event()

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == PROCESS_TASK:
            self.seen.set()
            _ = await self.gate.wait()
        return await call_next(context)


def client_app(mcp: RestartableMcpServer, scripted: StartTaskModel) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url)
    return App(connect, mcp.url, scripted.model, attempts=1, sleep=FastPolls()).build()


@asynccontextmanager
async def serving_server(
    server: FastMCP[None],
) -> AsyncGenerator[RestartableMcpServer]:
    """Serve `server` over HTTP, expecting what the services expect."""
    with (
        telemetry.ExpectedOutcomes(server_entry.EXPECTED_OUTCOMES),
        telemetry.ExpectedOutcomes(agent_entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            yield mcp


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


async def post_text(served: Served, text: str) -> str:
    response = await served.post_task({"text": text})
    assert response.status_code == 201
    return SUBMISSION.validate_json(response.content).task_id


async def test_parallel_and_later_calls_start_nothing_more(
    capfire: CaptureLogfire,
) -> None:
    holding = HoldToolCalls()
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(holding)
    scripted = StartTaskModel(calls_per_response=(2, 1))
    async with (
        serving_server(server) as mcp,
        serving(client_app(mcp, scripted)) as served,
    ):
        posting = asyncio.create_task(served.post_task({"text": "Once."}))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await holding.seen.wait()
        holding.gate.set()
        response = await posting
    task_id = SUBMISSION.validate_json(response.content).task_id
    assert response.status_code == 201
    assert logged_task_ids(capfire, CREATED) == [task_id]
    assert sorted(scripted.returns[0]) == sorted([f"task {task_id} started", ALREADY])
    assert scripted.returns[1] == [f"{ALREADY}: {task_id}"]
    assert logged_task_ids(capfire, WAIT) == [task_id]


async def test_overlapping_posts_start_their_own_tasks(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    both_prompted = asyncio.Barrier(2)

    async def rendezvous(_prompt: str) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await both_prompted.wait()

    scripted = StartTaskModel(rendezvous)
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    async with serving_server(server) as mcp:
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
        serving_server(server) as mcp,
        event_agent(mcp, model.agent()),
        serving(client_app(mcp, scripted)) as served,
        served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        task_id = await post_text(served, "Will fail.")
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
        create_server(result_timeout_seconds=EVENT_TIMEOUT),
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
        capfire, model, create_server(result_timeout_seconds=EVENT_TIMEOUT)
    )
    expected = Snapshot(task_id=task_id, status="failed", error="RuntimeError")
    assert frame == expected
    assert read == expected


async def test_a_task_nobody_hands_back_fails_at_the_servers_bound(
    capfire: CaptureLogfire,
) -> None:
    server = create_server(result_timeout_seconds=BOUND_SECONDS)
    async with (
        serving_server(server) as mcp,
        serving(client_app(mcp, StartTaskModel())) as served,
        served.events(graceful=True) as stream,
    ):
        task_id = await post_text(served, "Nobody answers.")
        event = await stream.next_event()
        read = await served.http.get(f"/tasks/{task_id}")
    expected = Snapshot(task_id=task_id, status="failed", error="no result within 0.5s")
    assert event["event"] == "task.failed"
    assert Snapshot.model_validate_json(event["data"]) == expected
    assert Snapshot.model_validate_json(read.content) == expected
    assert error_records(capfire) == []
