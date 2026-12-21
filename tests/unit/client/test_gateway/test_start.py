import asyncio
import secrets
from typing import Final

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_tasks import TasksExtension
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, REQUEST_TIMEOUT

from mcp_harness.client.gateway import (
    START_REFUSED,
    NotFoundError,
    ServerError,
    Snapshot,
    StartRefusedError,
    TaskServer,
)
from mcp_harness.contract import (
    PROTOCOL_ERROR,
    Session,
    UnavailableError,
)
from mcp_harness.contract.connection import ERROR_RESPONSE_MESSAGE, MCP_ERROR
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
)
from tests.spans import exception_types, logs
from tests.support.client import WARN, logged_task_ids, wait_for_logs
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import STALL_TIMEOUT, session_on
from tests.support.tasks import (
    RESULT,
    TEXT,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    rejected_task,
    wait_created,
)
from tests.support.unreachable import Rejecting, error_responses

READ_PAUSE: Final = 0.01
CALL: Final = "tools/call"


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
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            task_id = await TaskServer(session).start(TEXT)
            await wait_for_logs(capfire, "task created {task_id}", 1)
            await cancel_task(client, task_id)

        assert logged_task_ids(capfire, "task created {task_id}") == [task_id]

    @pytest.mark.asyncio
    async def test_a_submission_nobody_answers_is_unavailable_and_sent_once(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            held.hold(CALL)
            async with session_on(mcp, timeout=STALL_TIMEOUT) as session:
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(TEXT)

        cause = raised.value.__cause__
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == REQUEST_TIMEOUT
        assert held.seen[CALL] == 1

    @pytest.mark.asyncio
    async def test_an_error_response_to_the_submission_is_unavailable(self) -> None:
        app = Instance.create(result_timeout_seconds=STALL_TIMEOUT).http_app(
            path="/mcp"
        )
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(error_responses(app, CALL, count=1))
            async with session_on(mcp) as session:
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(TEXT)

        assert isinstance(raised.value.__cause__, PROTOCOL_ERROR)
        assert str(raised.value.__cause__) == ERROR_RESPONSE_MESSAGE

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_submission_is_refused(
        self,
    ) -> None:
        server = Instance.create(result_timeout_seconds=STALL_TIMEOUT)
        server.add_middleware(Rejecting(CALL))
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp) as session:
                with pytest.raises(StartRefusedError) as raised:
                    _ = await TaskServer(session).start(TEXT)

        cause = raised.value.__cause__
        assert str(raised.value) == START_REFUSED
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == INVALID_PARAMS

    @pytest.mark.asyncio
    async def test_a_rejected_submission_is_refused(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(StartRefusedError) as raised:
                _ = await TaskServer(session).start("")

        cause = raised.value.__cause__
        [refused] = logs(capfire, "start refused")
        assert str(raised.value) == START_REFUSED
        assert isinstance(cause, ToolError)
        assert (refused.attributes or {}).get("reason") == str(cause)
        assert (refused.attributes or {}).get("logfire.level_num") == WARN
        assert exception_types(refused) == []


class TestRead:
    @pytest.mark.asyncio
    async def test_reads_a_task_still_waiting_as_working(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp),
            ending_tasks(mcp),
        ):
            server = TaskServer(session)
            task_id = await server.start(TEXT)
            snapshot = await server.read(task_id)

        assert snapshot == Snapshot(task_id=task_id, status="working")

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_result_as_completed(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(TEXT)
            await hand_back_when_waiting(client, capfire, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_failure_as_failed_with_its_message(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(TEXT)
            await hand_back_failure_when_waiting(client, capfire, task_id, "x")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="failed", error="x")

    @pytest.mark.asyncio
    async def test_reads_a_docket_failure_as_failed_with_its_message(self) -> None:
        mcp = docket_failing_server()
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp),
        ):
            server = TaskServer(session)
            task_id = await server.start("this")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(
            task_id=task_id, status="failed", error="docket level failure for this"
        )

    @pytest.mark.asyncio
    async def test_reads_a_cancelled_task_as_cancelled(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(TEXT)
            await cancel_task(client, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                _ = await TaskServer(session).read("nope")

        assert task_reads(capfire) == []

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_the_gateways(
        self,
    ) -> None:
        async with rejected_task() as (server, task_id, _):
            with pytest.raises(ServerError, match="bad params for test") as raised:
                _ = await server.read(task_id)

        assert isinstance(raised.value.__cause__, PROTOCOL_ERROR)


class TestCancel:
    @pytest.mark.asyncio
    async def test_cancels_a_running_task(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp),
        ):
            server = TaskServer(session)
            task_id = await server.start(TEXT)
            await server.cancel(task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                await TaskServer(session).cancel("nope")

        assert [
            span.name
            for span in capfire.exporter.exported_spans
            if (span.attributes or {}).get("mcp.method.name") == "tasks/cancel"
        ] == []

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_the_gateways(
        self,
    ) -> None:
        async with rejected_task(method="tasks/cancel") as (
            server,
            task_id,
            rejecting,
        ):
            with pytest.raises(ServerError, match="bad params for test") as raised:
                await server.cancel(task_id)
            assert isinstance(raised.value.__cause__, PROTOCOL_ERROR)
            rejecting.armed = False


class TestRevise:
    @pytest.mark.asyncio
    async def test_starts_a_revision_linked_to_the_original(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp),
        ):
            server = TaskServer(session)
            original = await server.start(TEXT)
            await hand_back_when_waiting(client, capfire, original)
            _ = await settled(server, original)
            revision = await server.revise(original, "Name both.")
            await wait_created(capfire, revision)
            snapshot = await server.read(revision)

        [created] = [
            log
            for log in logs(capfire, "task created {task_id}")
            if (log.attributes or {}).get("task_id") == revision
        ]
        assert revision != original
        assert (created.attributes or {}).get("revision_of") == original
        assert snapshot == Snapshot(task_id=revision, status="working")

    @pytest.mark.asyncio
    async def test_a_refused_revision_is_refused_in_the_task_servers_terms(
        self,
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            mcp.add_middleware(Rejecting(CALL))
            with pytest.raises(StartRefusedError) as raised:
                _ = await TaskServer(session).revise("t1", "Name both.")

        cause = raised.value.__cause__
        assert str(raised.value) == START_REFUSED
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == INVALID_PARAMS
