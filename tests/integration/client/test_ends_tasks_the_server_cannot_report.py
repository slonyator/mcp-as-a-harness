"""The client agent ends a Task failed when the server answers its poll with an error.

The MCP server is real: Streamable HTTP on a loopback port, and it answers every
`tasks/get` with a JSON-RPC error of its own.
"""

import functools

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.trace import StatusCode

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import Session
from mcp_harness.mcp_server import create_server
from tests.spans import exception_types, logs
from tests.support.asgi import serving
from tests.support.client import WARN, FastPolls, StartTaskModel, logged_task_ids
from tests.support.following import FAILED_LOG, post, quiet, serving_server
from tests.support.tasks import RejectTaskReads

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

SHORT_RESULT_TIMEOUT = 0.5
WAIT_SPAN = "task wait {task_id}"


async def test_a_servers_own_poll_error_ends_the_task_failed_with_one_frame(
    capfire: CaptureLogfire,
) -> None:
    server = create_server(result_timeout_seconds=SHORT_RESULT_TIMEOUT)
    rejecting = RejectTaskReads()
    rejecting.armed = True
    server.add_middleware(rejecting)
    polls = FastPolls()
    async with serving_server(server.http_app(path="/mcp")) as mcp:
        client = App(
            functools.partial(Session.http, mcp.url),
            mcp.url,
            StartTaskModel().model,
            attempts=1,
            sleep=polls,
        ).build()
        async with serving(client) as served, served.events(graceful=True) as stream:
            task_id = await post(served)
            event = await stream.next_event()
            polled_at_the_end = len(polls.seconds)
            await quiet()

    frame = Snapshot.model_validate_json(event["data"])
    assert frame == Snapshot(
        task_id=task_id, status="failed", error="bad params for test"
    )
    assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
    assert [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, FAILED_LOG)
    ] == [WARN]
    assert len(polls.seconds) == polled_at_the_end
    [span] = logs(capfire, WAIT_SPAN)
    assert span.status.status_code is StatusCode.ERROR
    assert exception_types(span) == ["mcp.shared.exceptions.MCPError"]
