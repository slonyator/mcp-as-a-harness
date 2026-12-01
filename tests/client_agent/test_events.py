from typing import Final

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    Task,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.conftest import InMemoryClient, connect, tolerate_unclosed_push_stream
from tests.server_agent.helpers import logs

pytestmark = pytest.mark.asyncio

RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


async def _create_and_complete(client: InMemoryClient, description: str) -> Task:
    created = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    arguments = complete_task_arguments(created.task_id, RESULT)
    return task_from_result(await client.call_tool(COMPLETE_TASK, arguments))


async def test_events_streams_a_task_completed_right_after_connecting(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as stream,
        ):
            assert stream.status == 200
            task = await _create_and_complete(worker, "Some text.")
            event = await stream.next_event()
    assert stream.headers[b"content-type"].startswith(b"text/event-stream")
    assert set(event) == {"event", "id", "data"}
    assert event["event"] == "task.completed"
    assert event["id"] == task.task_id
    assert Task.model_validate_json(event["data"]) == task
    [log] = logs(capfire, "task result {task_id}")
    assert log.attributes is not None
    assert log.attributes["task_id"] == task.task_id
    assert log.attributes["logfire.msg"] == f"task result {task.task_id}"
