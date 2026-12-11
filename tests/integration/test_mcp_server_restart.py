"""The client agent keeps working across an MCP server restart.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running app. No Task is in flight during any outage here.
"""

import asyncio
import functools
from typing import Final

import httpx2
import pytest
from fastapi import FastAPI
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.tasks import Receipt
from mcp_harness.contract import Session
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT
from tests.spans import logs
from tests.support.asgi import Served, serving
from tests.support.client import (
    FastPolls,
    StartTaskModel,
    connection_logs,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import hand_back
from tests.support.unreachable import error_responses

pytestmark = pytest.mark.asyncio

SUBMISSION: Final = TypeAdapter(Receipt)
RESULT_LOG: Final = "task result {task_id}"
CREATED_LOG: Final = "task created {task_id}"
STATUS_READ: Final = "MCP send tasks/get"


def app_for(mcp: RestartableMcpServer) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url)
    return App(
        connect, mcp.url, StartTaskModel().model, attempts=1, sleep=FastPolls()
    ).build()


async def post(served: Served, text: str) -> str:
    """POST a text and return the id of the Task it started."""
    response = await served.post_task({"text": text})
    assert response.status_code == 201
    return SUBMISSION.validate_json(response.content).task_id


async def completed_and_followed(
    mcp: RestartableMcpServer, served: Served, capfire: CaptureLogfire, text: str
) -> str:
    """Start a Task, hand its result back and wait until the wait logged it."""
    task_id = await post(served, text)
    async with Session.http(mcp.url) as worker:
        _ = await hand_back(worker, task_id)
    await wait_for_logs(capfire, RESULT_LOG, 1)
    return task_id


async def get(app: Served, path: str) -> httpx2.Response:
    """GET a response that ends; an event stream that opens instead times out."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await app.http.get(path)


def assert_unavailable(response: httpx2.Response) -> None:
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.content == b'{"detail":"MCP server unavailable"}'


def status_reads(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name == STATUS_READ
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


async def test_a_read_after_the_server_stopped_gets_503(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        task_id = await completed_and_followed(mcp, served, capfire, "Then stop.")
        await mcp.stop()
        before = len(status_reads(capfire))
        response = await get(served, f"/tasks/{task_id}")
    assert_unavailable(response)
    assert len(status_reads(capfire)) == before + 1


async def test_a_post_during_an_outage_gets_503(capfire: CaptureLogfire) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        async with asyncio.timeout(EVENT_TIMEOUT):
            response = await served.post_task({"text": "During the outage."})
    assert_unavailable(response)
    assert not [
        span
        for span in capfire.exporter.exported_spans
        if span.name.startswith("POST /tasks")
        and any(event.name == "exception" for event in span.events)
    ]


async def test_a_post_after_an_outage_creates_a_task() -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        async with asyncio.timeout(EVENT_TIMEOUT):
            during = await served.post_task({"text": "During the outage."})
        await mcp.start()
        created = [
            await served.post_task({"text": "After the outage."}),
            await served.post_task({"text": "Once more."}),
        ]
        found = [
            await served.http.get(
                f"/tasks/{SUBMISSION.validate_json(response.content).task_id}"
            )
            for response in created
        ]
    assert_unavailable(during)
    assert [response.status_code for response in created] == [201, 201]
    assert [response.status_code for response in found] == [200, 200]
    assert [Snapshot.model_validate_json(r.content).status for r in found] == [
        "working",
        "working",
    ]


async def test_a_post_after_an_idle_restart_creates_a_task(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        task_id = await post(served, "After the restart.")
        read = await served.http.get(f"/tasks/{task_id}")
    assert logged_task_ids(capfire, CREATED_LOG) == [task_id]
    assert Snapshot.model_validate_json(read.content).status == "working"
    assert connection_logs(capfire) == []


async def test_a_restart_that_no_request_hits_keeps_the_client(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        task_id = await completed_and_followed(mcp, served, capfire, "After it.")
    assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
    assert logs(capfire, "task wait {task_id}")
    assert connection_logs(capfire) == []


async def test_a_server_that_answers_with_an_http_error_gets_503_then_recovers(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        task_id = await completed_and_followed(mcp, served, capfire, "Then break.")
        await mcp.stop()
        broken = error_responses(
            create_server().http_app(path="/mcp"), "tasks/get", count=1
        )
        await mcp.start(broken)
        refused = await get(served, f"/tasks/{task_id}")
        recovered = await get(served, f"/tasks/{task_id}")
    assert_unavailable(refused)
    assert recovered.status_code == 404
