import asyncio
import secrets
from typing import Final, final, override

import pytest
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_tasks import TasksExtension
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS

from mcp_harness.client.gateway import (
    NotFoundError,
    Snapshot,
    TaskServer,
)
from mcp_harness.contract import (
    PROTOCOL_ERROR,
    Session,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
)
from tests.support.client import logged_task_ids
from tests.support.tasks import (
    RESULT,
    TEXT,
    cancel_task,
    hand_back,
    hand_back_failure,
)

READ_PAUSE: Final = 0.01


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
            await cancel_task(client, task_id)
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
