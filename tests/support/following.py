"""The whole stack for the outage and cancel scenarios: server, event agent, client."""

import asyncio
import functools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import logfire
import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import TypeAdapter
from starlette.applications import Starlette

from mcp_harness import telemetry
from mcp_harness.client.api import App
from mcp_harness.client.routes import Receipt
from mcp_harness.contract import Session
from mcp_harness.mcp_server import __main__ as server_entry
from mcp_harness.server_agent import __main__ as agent_entry
from mcp_harness.server_agent.tasks import Worker
from tests.conftest import tolerate_unclosed_push_stream
from tests.spans import error_records
from tests.support.asgi import ASGIApp, Served, serving
from tests.support.client import (
    FastPolls,
    ScriptedReview,
    http_health,
    skill_read,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer, holding_app
from tests.support.server_agent import RecordingModel, WorkerConnect, event_agent
from tests.support.sessions import STALL_TIMEOUT
from tests.support.tasks import wait_created
from tests.support.unreachable import ErrorResponses, Unanswered

SUBMISSION: Final = TypeAdapter(Receipt)
GET: Final = "tasks/get"
CANCEL: Final = "tasks/cancel"
LOST_LOG: Final = "task connection lost {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
SETTLE: Final = 0.3
AGENT_RUN: Final = "agent run {task_id}"


@dataclass(frozen=True, slots=True)
class Rig:
    """A running stack: `gate` releases the event agent's model."""

    mcp: RestartableMcpServer
    served: Served
    polls: FastPolls
    held: Unanswered
    errors: ErrorResponses
    gate: asyncio.Event
    model: RecordingModel


@asynccontextmanager
async def serving_server(
    app: Starlette | ASGIApp,
) -> AsyncGenerator[RestartableMcpServer]:
    """Serve `app` over HTTP, expecting what the MCP server and event agent expect."""
    with (
        telemetry.ExpectedOutcomes(server_entry.EXPECTED_OUTCOMES),
        telemetry.ExpectedOutcomes(agent_entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(app)
            yield mcp


@asynccontextmanager
async def rig(
    *,
    attempts: int = 3,
    request_timeout: float | None = STALL_TIMEOUT,
    instrument: bool = False,
    worker: Worker | None = None,
    worker_connect: WorkerConnect | None = None,
    review: ScriptedReview | None = None,
) -> AsyncGenerator[Rig]:
    """Serve the MCP server, run the event agent held on `gate`, and serve the app.

    The app's session bounds each request at `request_timeout`. The requests
    `errors` is armed for get a bare HTTP 500. With `instrument`, the app's
    requests are traced as `__main__` traces them, which the caller must scope
    with `instrumentation_undone`.
    """
    held, app = holding_app()
    errors = ErrorResponses(app, method="", count=0)
    gate = asyncio.Event()
    model = RecordingModel()
    polls = FastPolls()
    async with serving_server(errors) as mcp:
        connect = (
            functools.partial(
                Session.http, mcp.url, EventsClientExtension(), timeout=request_timeout
            )
            if request_timeout is not None
            else functools.partial(Session.http, mcp.url, EventsClientExtension())
        )
        client = App(
            connect,
            http_health(mcp.url),
            (review or ScriptedReview()).model,
            attempts=attempts,
            sleep=polls,
        ).build()
        if instrument:
            _ = logfire.instrument_fastapi(client)
        async with (
            event_agent(mcp, worker or model.worker(gate), worker_connect),
            serving(client) as served,
        ):
            yield Rig(mcp, served, polls, held, errors, gate, model)


async def post(served: Served, text: str = "Some text.") -> str:
    """POST a text and return the id of the Task it started."""
    response = await served.post_task({"text": text})
    assert response.status_code == 201
    return SUBMISSION.validate_json(response.content).task_id


async def post_created(
    r: Rig, capfire: CaptureLogfire, text: str = "Some text."
) -> str:
    """POST a text and return its Task id once the event agent waits on its model."""
    task_id = await post(r.served, text)
    await wait_created(capfire, task_id)
    await skill_read(capfire)
    return task_id


def agent_run_errors(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """The event agent's runs that ended as an error."""
    return [span for span in error_records(capfire) if span.name == AGENT_RUN]


async def release_agent(r: Rig, capfire: CaptureLogfire) -> None:
    """Let the held event agent finish its run, and wait until it did."""
    r.gate.set()
    await wait_for_logs(capfire, AGENT_RUN, 1)


async def quiet(seconds: float = SETTLE) -> None:
    """Let a real moment pass, in which nothing is expected to happen."""
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(seconds):
            _ = await asyncio.Event().wait()
