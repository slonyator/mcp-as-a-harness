import asyncio
import json
import secrets
from contextlib import aclosing
from typing import Final, final, override

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.client_models import ClientCreateTaskResult
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS
from mcp_types import CallToolRequestParams
from pydantic import BaseModel, JsonValue

from mcp_harness.client.gateway import (
    NotFoundError,
    Snapshot,
    Subscription,
    TaskServer,
    UnreadableError,
)
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    PROCESS_TASK,
    PROTOCOL_ERROR,
    TASK_COMPLETED,
    Session,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.support.client import create_and_complete, logged_task_ids
from tests.support.tasks import RESULT, TEXT, hand_back, hand_back_failure

READ_PAUSE: Final = 0.01


class Malformed(BaseModel):
    other: int


def disconnected() -> bool:
    return False


async def take_through(subscription: Subscription, task_id: str) -> list[str]:
    received: list[str] = []
    with tolerate_unclosed_push_stream():
        async with aclosing(aiter(subscription)) as task_ids:
            async with asyncio.timeout(EVENT_TIMEOUT):
                while task_id not in received:
                    received.append(await anext(task_ids))
    return received


async def drain(subscription: Subscription) -> list[str]:
    with tolerate_unclosed_push_stream():
        async with (
            asyncio.timeout(EVENT_TIMEOUT),
            aclosing(aiter(subscription)) as task_ids,
        ):
            return [task_id async for task_id in task_ids]


def malformed_server() -> tuple[FastMCP[None], EventsExtension]:
    server: FastMCP[None] = FastMCP("malformed")
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(TASK_COMPLETED)(Malformed)
    return (server, events)


@final
class InvalidResult(Middleware):
    """Answer get_task with content that breaks the tool's schema."""

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name != GET_TASK:
            return await call_next(context)
        content: dict[str, JsonValue] = {"unexpected": True}
        return ToolResult(structured_content=content)


class TestGet:
    @pytest.mark.asyncio
    async def test_returns_the_task_as_stored_on_the_server(self) -> None:
        server = create_server()
        async with (
            Session(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = task_from_result(
                await worker.call_tool(CREATE_TASK, create_task_arguments("Text."))
            )
            fetched = await TaskServer(events).get(created.task_id)

        assert fetched == created

    @pytest.mark.asyncio
    async def test_raises_the_servers_answer_for_an_unknown_task(self) -> None:
        server = create_server()
        async with Session(lambda: connect(server), attempts=1) as events:
            with pytest.raises(NotFoundError, match="Unknown task_id: nope") as raised:
                _ = await TaskServer(events).get("nope")
        assert isinstance(raised.value.__cause__, ToolError)

    @pytest.mark.asyncio
    async def test_raises_a_fetch_failure_for_a_result_that_breaks_the_schema(
        self,
    ) -> None:
        server = create_server()
        server.add_middleware(InvalidResult())
        async with Session(lambda: connect(server), attempts=1) as events:
            with pytest.raises(UnreadableError) as raised:
                _ = await TaskServer(events).get("any")
        assert isinstance(raised.value.__cause__, RuntimeError)


class TestSubscribe:
    @pytest.mark.asyncio
    async def test_delivers_only_completions_after_the_call(self) -> None:
        with tolerate_unclosed_push_stream():
            server = create_server()
            async with (
                Session(lambda: connect(server), attempts=1) as events,
                connect(server) as worker,
            ):
                _ = await create_and_complete(worker, "Before.")
                subscription = await TaskServer(events).subscribe()
                after = await create_and_complete(worker, "After.")

                assert await take_through(subscription, after.task_id) == [
                    after.task_id
                ]

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_server_is_there(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            server, emitter = malformed_server()
            async with Session(lambda: connect(server), attempts=1) as events:
                subscription = await TaskServer(events).subscribe()
                await emitter.emit(Malformed(other=1), event_id="x")

                with pytest.raises(ValueError, match="task_id"):
                    _ = await drain(subscription)

    @pytest.mark.asyncio
    async def test_ends_cleanly_when_the_server_goes_away(self) -> None:
        server = create_server()
        async with Session(lambda: connect(server), attempts=1) as events:
            subscription = await TaskServer(events).subscribe()
            with tolerate_unclosed_push_stream():
                draining = asyncio.create_task(drain(subscription))
                await asyncio.sleep(0)
                await events.aclose()
                ended = await draining

        assert ended == []


class TestFollow:
    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_client_is_connected(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            server, emitter = malformed_server()
            async with Session(lambda: connect(server), attempts=1) as events:
                following = await TaskServer(events).follow()
                await emitter.emit(Malformed(other=1), event_id="x")

                with pytest.raises(ValueError, match="task_id"):
                    _ = await drain(following)


@final
class RejectTaskReads(Middleware):
    """Answer every tasks/get with an invalid-params error of its own."""

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if context.method == "tasks/get":
            raise MCPError(INVALID_PARAMS, "bad params for test")
        return await call_next(context)


def docket_failing_server() -> FastMCP[None]:
    """A server whose process_task fails in Docket instead of handing back."""
    server: FastMCP[None] = FastMCP("docket-failing")
    suffix = secrets.token_hex(16)
    server.add_extension(TasksExtension(url=f"memory://{suffix}", name=suffix))

    async def process_task(description: str) -> str:
        raise MCPError(INTERNAL_ERROR, f"docket level failure for {description}")

    _ = server.tool(process_task, task=TaskConfig(mode="required"))
    return server


async def cancel(client: InMemoryClient, task_id: str) -> None:
    fields = {
        "taskId": task_id,
        "status": "working",
        "createdAt": "",
        "lastUpdatedAt": "",
        "resultType": "task",
    }
    created = ClientCreateTaskResult.model_validate_json(json.dumps(fields))
    await ToolTask(client, PROCESS_TASK, created).cancel()


async def settled(server: TaskServer, task_id: str) -> Snapshot:
    """Read the Task until it leaves `working`."""
    for _ in range(int(EVENT_TIMEOUT / READ_PAUSE)):
        snapshot = await server.read(task_id)
        if snapshot.status != "working":
            return snapshot
        await asyncio.sleep(READ_PAUSE)
    msg = f"task {task_id} never left working"
    raise AssertionError(msg)


def task_reads(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("mcp.method.name") == "tasks/get"
    ]


class TestStart:
    @pytest.mark.asyncio
    async def test_starts_process_task_and_returns_its_id(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            task_id = await TaskServer(session).start(client, TEXT)

        assert logged_task_ids(capfire, "task created {task_id}") == [task_id]


class TestRead:
    @pytest.mark.asyncio
    async def test_reads_a_task_still_waiting_as_working(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            snapshot = await server.read(task_id)

        assert snapshot == Snapshot(task_id=task_id, status="working")

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_result_as_completed(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            _ = await hand_back(client, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_failure_as_failed_with_its_message(
        self,
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            _ = await hand_back_failure(client, task_id, "x")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="failed", error="x")

    @pytest.mark.asyncio
    async def test_reads_a_docket_failure_as_failed_with_its_message(self) -> None:
        mcp = docket_failing_server()
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, "this")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(
            task_id=task_id, status="failed", error="docket level failure for this"
        )

    @pytest.mark.asyncio
    async def test_reads_a_cancelled_task_as_cancelled(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await cancel(client, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                _ = await TaskServer(session).read("nope")

        assert task_reads(capfire) == []

    @pytest.mark.asyncio
    async def test_a_task_the_server_forgot_is_not_found(self) -> None:
        started_on = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        asked = create_server()
        async with (
            Session(lambda: connect(asked), attempts=1) as session,
            connect(started_on) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            with pytest.raises(NotFoundError, match=f"task {task_id} not found"):
                _ = await server.read(task_id)

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_itself(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(RejectTaskReads())
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                _ = await server.read(task_id)


class TestPoll:
    @pytest.mark.asyncio
    async def test_returns_the_status_and_the_servers_poll_interval(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            polled = await server.poll(task_id)

        assert polled == (Snapshot(task_id=task_id, status="working"), 5.0)
