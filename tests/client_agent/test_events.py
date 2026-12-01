import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.listener import completed_tasks
from mcp_harness.contract import Task
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import CreateTaskModel, create_and_complete
from tests.conftest import connect, tolerate_unclosed_push_stream
from tests.server_agent.helpers import logs

pytestmark = pytest.mark.asyncio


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
            task = await create_and_complete(worker, "Some text.")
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


async def test_events_delivers_a_completion_during_an_agent_run() -> None:
    server = create_server()
    delivered: list[tuple[str, str]] = []

    async def complete_elsewhere(_prompt: str) -> None:
        # Runs inside the POST's first model request.
        task = await create_and_complete(worker, "Elsewhere.")
        delivered.append((task.task_id, (await stream.next_event())["id"]))

    scripted = CreateTaskModel(before_tool_call=complete_elsewhere)
    app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as stream,
        ):
            response = await served.post_task({"text": "Mine."})
    assert response.status_code == 201
    [(completed, streamed)] = delivered
    assert streamed == completed


def _hold_subscriptions(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Keep every subscription from opening its stream until the gate is set."""
    gate = asyncio.Event()

    async def held[TransportT: ClientTransport](
        client: Client[TransportT], subscription: EventSubscription
    ) -> AsyncGenerator[Task]:
        _ = await gate.wait()
        async with aclosing(completed_tasks(client, subscription)) as tasks:
            async for task in tasks:
                yield task

    monkeypatch.setattr("mcp_harness.client_agent.tasks.completed_tasks", held)
    return gate


async def test_events_delivers_a_completion_that_precedes_the_open_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate = _hold_subscriptions(monkeypatch)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, connect(server) as worker:
            _ = await create_and_complete(worker, "Before connecting.")
            async with served.events() as stream:
                task = await create_and_complete(worker, "While connected.")
                gate.set()
                event = await stream.next_event()
    assert event["id"] == task.task_id


async def test_events_sends_each_completion_to_every_connected_client(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as first,
        ):
            async with served.events() as second:
                one = await create_and_complete(worker, "One.")
                received = [await first.next_event(), await second.next_event()]
            two = await create_and_complete(worker, "Two.")
            remaining = await first.next_event()
    assert [event["id"] for event in received] == [one.task_id, one.task_id]
    assert remaining["id"] == two.task_id
    fetched = [
        span.attributes["task_id"]
        for span in logs(capfire, "task result {task_id}")
        if span.attributes is not None
    ]
    assert fetched == [one.task_id, one.task_id, two.task_id]


async def test_events_stream_fails_when_a_task_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def unreadable[TransportT: ClientTransport](
        _client: Client[TransportT], task_id: str
    ) -> Task:
        msg = f"unreadable task {task_id}"
        raise RuntimeError(msg)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", unreadable)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)

    async def follow_one_task() -> None:
        async with served.events() as stream:
            _ = await create_and_complete(worker, "Some text.")
            _ = await stream.rest()

    with tolerate_unclosed_push_stream():
        async with serving(app) as served, connect(server) as worker:
            with pytest.raises(ExceptionGroup) as raised:
                await follow_one_task()
    assert raised.group_contains(RuntimeError, match="unreadable task", depth=None)
