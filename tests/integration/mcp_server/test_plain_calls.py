"""A client without the Tasks extension gets the result a Task client gets."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Final

import httpx2
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire
from opentelemetry.trace import SpanKind
from pydantic import JsonValue

from mcp_harness.contract import PROCESS_TASK, Payload, Refusal, TaskCreated
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, exception_types, logs
from tests.support.tasks import (
    RESULT,
    TEXT,
    claim,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    result_of,
    served,
    start_task,
    text_of,
    work_off,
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
        "name": PROCESS_TASK,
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
        "mcp-name": PROCESS_TASK,
    }
    return headers, call(TEXT, MODERN_META)


pytestmark = [
    pytest.mark.asyncio,
]


async def test_a_plain_call_over_http_returns_the_result_a_task_call_gets(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            listed = await plain.list_tools()
            calling = asyncio.create_task(
                plain.call_tool(PROCESS_TASK, Payload.process(TEXT))
            )
            task = await start_task(worker)
            occurrences = await heard.wait_for(2)
            await work_off(worker, occurrences)
            called = await asyncio.wait_for(calling, EVENT_TIMEOUT)
            final_state = await ended(task)

    assert [tool.name for tool in listed] == [PROCESS_TASK]
    assert [TaskCreated.parse(each).description for each in occurrences] == [TEXT] * 2
    assert called.is_error is False
    assert result_of(called) == RESULT
    assert outcome_of(final_state).structured_content == RESULT
    assert len(logs(capfire, "task completed {task_id}")) == 1 + 1
    assert error_records(capfire) == []


async def test_a_plain_call_over_http_nobody_answers_records_no_server_error(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=0.2)
    async with served(server) as (worker, _):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            timed_out = await plain.call_tool(
                PROCESS_TASK, Payload.process(TEXT), raise_on_error=False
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
                    PROCESS_TASK, Payload.process(TEXT), raise_on_error=False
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
