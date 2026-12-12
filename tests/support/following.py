"""The whole stack for the outage and cancel scenarios: server, event agent, client."""

import asyncio
import functools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import pytest
from pydantic import TypeAdapter
from starlette.applications import Starlette

from mcp_harness import telemetry
from mcp_harness.client.api import App
from mcp_harness.client.tasks import Receipt
from mcp_harness.contract import Session
from mcp_harness.mcp_server import __main__ as server_entry
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import __main__ as agent_entry
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.asgi import Served, serving
from tests.support.client import FastPolls, StartTaskModel
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import RecordingModel, event_agent
from tests.support.sessions import STALL_TIMEOUT
from tests.support.unreachable import Unanswered, error_responses

SUBMISSION: Final = TypeAdapter(Receipt)
GET: Final = "tasks/get"
CANCEL: Final = "tasks/cancel"
LOST_LOG: Final = "task connection lost {task_id}"
RESULT_LOG: Final = "task result {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
SETTLE: Final = 0.3


@dataclass(frozen=True, slots=True)
class Rig:
    """A running stack: `gate` releases the event agent's model."""

    mcp: RestartableMcpServer
    served: Served
    polls: FastPolls
    held: Unanswered
    gate: asyncio.Event
    model: RecordingModel


@asynccontextmanager
async def rig(
    *,
    attempts: int = 3,
    request_timeout: float | None = STALL_TIMEOUT,
    error_responses_on: str | None = None,
    errors: int = 0,
) -> AsyncGenerator[Rig]:
    """Serve the MCP server, run the event agent held on `gate`, and serve the app.

    The app's session bounds each request at `request_timeout`. The first `errors`
    requests naming `error_responses_on` get a bare HTTP 500.
    """
    held = Unanswered()
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(held)
    app: Starlette = server.http_app(path="/mcp")
    if error_responses_on is not None:
        app = error_responses(app, error_responses_on, count=errors)
    gate = asyncio.Event()
    model = RecordingModel()
    polls = FastPolls()
    with (
        telemetry.ExpectedOutcomes(server_entry.EXPECTED_OUTCOMES),
        telemetry.ExpectedOutcomes(agent_entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(app)
            connect = (
                functools.partial(Session.http, mcp.url, timeout=request_timeout)
                if request_timeout is not None
                else functools.partial(Session.http, mcp.url)
            )
            client = App(
                connect,
                mcp.url,
                StartTaskModel().model,
                attempts=attempts,
                sleep=polls,
            ).build()
            async with (
                event_agent(mcp, model.agent(gate)),
                serving(client) as served,
            ):
                yield Rig(mcp, served, polls, held, gate, model)
            gate.set()


async def post(served: Served, text: str = "Some text.") -> str:
    """POST a text and return the id of the Task it started."""
    response = await served.post_task({"text": text})
    assert response.status_code == 201
    return SUBMISSION.validate_json(response.content).task_id


async def quiet(seconds: float = SETTLE) -> None:
    """Let a real moment pass, in which nothing is expected to happen."""
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(seconds):
            _ = await asyncio.Event().wait()
