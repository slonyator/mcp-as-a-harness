"""A client without the Tasks extension gets the result a Task client gets."""

import asyncio
import signal
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import ExitStack, asynccontextmanager, suppress
from typing import Final

import httpx2
import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.trace import SpanKind
from pydantic import JsonValue, TypeAdapter

from mcp_harness import telemetry
from mcp_harness.contract import (
    ANALYZE_TEXT,
    PROTOCOL_ERROR,
    WORK_AVAILABLE,
    Payload,
    Refusal,
    Session,
    TaskCreated,
    TaskResult,
    UnavailableError,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, exception_types, logs
from tests.support.http_server import GRACE_SECONDS, RestartableMcpServer, deployed_app
from tests.support.sessions import drain
from tests.support.tasks import (
    REQUESTER_TOOLS,
    RESULT,
    STREAM_ENDED,
    TEXT,
    claim,
    ended,
    hand_back,
    hand_back_failure,
    known_by_id,
    outcome_of,
    result_of,
    served,
    start_task,
    text_of,
)

ACCEPT: Final = {"accept": "application/json, text/event-stream"}
INITIALIZE: Final[dict[str, JsonValue]] = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "plain", "version": "0"},
    },
}
INITIALIZED: Final[dict[str, JsonValue]] = {
    "jsonrpc": "2.0",
    "method": "notifications/initialized",
}


MODERN: Final = "2026-07-28"
MODERN_META: Final[dict[str, JsonValue]] = {
    "io.modelcontextprotocol/protocolVersion": MODERN,
    "io.modelcontextprotocol/clientInfo": {"name": "plain", "version": "0"},
    "io.modelcontextprotocol/clientCapabilities": {},
}
type Request = tuple[dict[str, str], dict[str, JsonValue]]


def call(text: str, meta: dict[str, JsonValue] | None = None) -> dict[str, JsonValue]:
    params: dict[str, JsonValue] = {
        "name": ANALYZE_TEXT,
        "arguments": Payload.process(text),
    }
    if meta is not None:
        params["_meta"] = meta
    return {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": params}


async def legacy(http: httpx2.AsyncClient, url: str) -> Request:
    """The headers and body of a plain call on a session opened by a handshake."""
    opened = await http.post(url, json=INITIALIZE)
    session = {**ACCEPT, "mcp-session-id": opened.headers["mcp-session-id"]}
    _ = await http.post(url, json=INITIALIZED, headers=session)
    return session, call(TEXT)


async def modern(http: httpx2.AsyncClient, url: str) -> Request:
    """The headers and body of a plain call that needs no handshake."""
    del http, url
    headers = {
        **ACCEPT,
        "mcp-protocol-version": MODERN,
        "mcp-method": "tools/call",
        "mcp-name": ANALYZE_TEXT,
    }
    return headers, call(TEXT, MODERN_META)


pytestmark = [
    pytest.mark.asyncio,
]


async def test_a_plain_call_over_http_returns_the_result_a_task_call_gets(
    capfire: CaptureLogfire,
) -> None:
    plain_text, task_text = "Plain text.", "Task text."
    results = {
        plain_text: TaskResult(summary="Plain.", keywords=["p", "q", "r"]),
        task_text: TaskResult(summary="Task.", keywords=["x", "y", "z"]),
    }
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            listed = await plain.list_tools()
            calling = asyncio.create_task(
                plain.call_tool(ANALYZE_TEXT, Payload.process(plain_text))
            )
            _ = await heard.wait_for(1)
            task = await start_task(worker, task_text)
            occurrences = await heard.wait_for(2)
            for occurrence in reversed(occurrences):
                description = TaskCreated.parse(occurrence).description
                accepted = await hand_back(
                    worker, occurrence.event_id, results[description]
                )
                assert accepted.is_error is False
            called = await asyncio.wait_for(calling, EVENT_TIMEOUT)
            final_state = await ended(task)

    assert [tool.name for tool in listed] == REQUESTER_TOOLS
    assert [TaskCreated.parse(each).description for each in occurrences] == [
        plain_text,
        task_text,
    ]
    assert called.is_error is False
    assert result_of(called) == results[plain_text]
    assert outcome_of(final_state).structured_content == results[task_text]
    assert len(logs(capfire, "task completed {task_id}")) == 1 + 1
    [announced] = logs(capfire, "task ended {task_id}")
    assert (announced.attributes or {})["task_id"] == task.task_id
    assert error_records(capfire) == []


async def test_the_tasks_extension_cannot_read_or_cancel_a_pending_plain_call() -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            calling = asyncio.create_task(
                plain.call_tool(ANALYZE_TEXT, Payload.process(TEXT))
            )
            [occurrence] = await heard.wait_for(1)
            handle = known_by_id(worker, occurrence.event_id)
            async with asyncio.timeout(EVENT_TIMEOUT):
                with pytest.raises(PROTOCOL_ERROR) as read:
                    _ = await handle.status()
                with pytest.raises(PROTOCOL_ERROR) as cancelled:
                    await handle.cancel()
            accepted = await hand_back(worker, occurrence.event_id)
            called = await asyncio.wait_for(calling, EVENT_TIMEOUT)

    for refused in (read, cancelled):
        assert "-32602" in repr(refused.value)
        assert f"Task {occurrence.event_id} not found" in str(refused.value)
    assert accepted.is_error is False
    assert called.is_error is False
    assert result_of(called) == RESULT


async def test_a_plain_call_over_http_nobody_answers_records_no_server_error(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=0.2)
    async with served(server) as (worker, _):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            timed_out = await asyncio.wait_for(
                plain.call_tool(
                    ANALYZE_TEXT, Payload.process(TEXT), raise_on_error=False
                ),
                EVENT_TIMEOUT,
            )

    assert timed_out.is_error is True
    assert text_of(timed_out) == "no result within 0.2s"
    assert len(logs(capfire, "task timed out {task_id}")) == 1
    assert [
        span for span in error_records(capfire) if span.kind is not SpanKind.CLIENT
    ] == []
    assert all(exception_types(span) == [] for span in error_records(capfire))


async def test_a_plain_call_over_http_a_worker_fails_records_no_server_error(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            calling = asyncio.create_task(
                plain.call_tool(
                    ANALYZE_TEXT, Payload.process(TEXT), raise_on_error=False
                )
            )
            [occurrence] = await heard.wait_for(1)
            _ = await hand_back_failure(worker, occurrence.event_id, "gave up")
            failed = await asyncio.wait_for(calling, EVENT_TIMEOUT)

    assert failed.is_error is True
    assert text_of(failed) == "gave up"
    assert len(logs(capfire, "task errored {task_id}")) == 1
    assert [
        span for span in error_records(capfire) if span.kind is not SpanKind.CLIENT
    ] == []
    assert all(exception_types(span) == [] for span in error_records(capfire))


@pytest.mark.parametrize("opening", [legacy, modern])
async def test_a_plain_call_whose_caller_disconnected_is_not_waiting(
    opening: Callable[[httpx2.AsyncClient, str], Awaitable[Request]],
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        url = worker.transport.url
        async with httpx2.AsyncClient(headers=ACCEPT) as http:
            headers, body = await opening(http, url)
            calling = asyncio.create_task(http.post(url, json=body, headers=headers))
            [occurrence] = await heard.wait_for(1)
            _ = calling.cancel()
            with suppress(asyncio.CancelledError):
                _ = await calling
        await asyncio.sleep(0.5)
        handed = await hand_back(worker, occurrence.event_id)
        claimed = await claim(worker, occurrence.event_id, "worker")

    assert handed.is_error is True
    assert text_of(handed) == Refusal.NOT_WAITING.text(occurrence.event_id)
    assert claimed == "not_waiting"
    assert [
        span for span in error_records(capfire) if span.kind is not SpanKind.CLIENT
    ] == []
    assert all(exception_types(span) == [] for span in error_records(capfire))


def message_of(answer: httpx2.Response) -> dict[str, JsonValue]:
    """The JSON-RPC message of an answer sent as JSON or as a server-sent event."""
    data = answer.text
    if answer.headers["content-type"].startswith("text/event-stream"):
        [data] = [
            line.removeprefix("data:").strip()
            for line in answer.text.splitlines()
            if line.startswith("data:")
        ]
    return TypeAdapter(dict[str, JsonValue]).validate_json(data)


@asynccontextmanager
async def deployed(server: FastMCP[None]) -> AsyncGenerator[RestartableMcpServer]:
    """Serve `server` as deployed, with the stream a stop ends tolerated."""
    mcp = RestartableMcpServer()
    await mcp.start(deployed_app(server))
    try:
        with ExitStack() as tolerated:
            _ = tolerated.enter_context(tolerate_unclosed_push_stream())
            _ = tolerated.enter_context(telemetry.ExpectedOutcomes((STREAM_ENDED,)))
            yield mcp
    finally:
        await mcp.stop()


@pytest.mark.parametrize("opening", [legacy, modern])
async def test_a_stop_ends_a_pending_plain_call_with_an_orderly_answer(
    opening: Callable[[httpx2.AsyncClient, str], Awaitable[Request]],
    capfire: CaptureLogfire,
) -> None:
    previous = signal.signal(signal.SIGTERM, lambda _signum, _frame: None)
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    try:
        async with (
            deployed(server) as mcp,
            asyncio.timeout(EVENT_TIMEOUT * 2),
            Session(
                lambda: Session.http(mcp.url, EventsClientExtension()), attempts=1
            ) as session,
            httpx2.AsyncClient(headers=ACCEPT) as http,
        ):
            feed = await session.follow(WORK_AVAILABLE)
            following = asyncio.create_task(drain(aiter(feed)))
            await feed.wait_active()
            headers, body = await opening(http, mcp.url)
            calling = asyncio.create_task(
                http.post(mcp.url, json=body, headers=headers)
            )
            _ = await anext(aiter(feed))
            began = time.monotonic()
            signal.raise_signal(signal.SIGTERM)
            await mcp.drain()
            answer = await calling
            elapsed = time.monotonic() - began
            [loss] = await asyncio.gather(following, return_exceptions=True)
    finally:
        _ = signal.signal(signal.SIGTERM, previous)

    assert isinstance(loss, UnavailableError)
    assert answer.status_code == 200
    message = message_of(answer)
    assert message["id"] == body["id"]
    result = TypeAdapter(dict[str, JsonValue]).validate_python(message["result"])
    assert result["isError"] is True
    assert result["content"] == [{"type": "text", "text": "the server is stopping"}]
    assert elapsed < GRACE_SECONDS
    assert error_records(capfire) == []
