import asyncio
import contextlib
import secrets
from typing import Final

import httpx2
import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_tasks import TasksExtension
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, REQUEST_TIMEOUT

from mcp_harness.client.gateway import (
    NotFoundError,
    Snapshot,
    TaskServer,
)
from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    Session,
    UnavailableError,
)
from mcp_harness.contract.connection import ERROR_RESPONSE_MESSAGE, MCP_ERROR
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
)
from tests.support.client import logged_task_ids, wait_for_logs
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import STALL_TIMEOUT, serve_holding, session_on
from tests.support.tasks import (
    RESULT,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
)
from tests.support.unreachable import Fault, Rejecting, ToolFault, error_responses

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
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            task_id = await TaskServer(session).start(client, TEXT)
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
            async with (
                session_on(mcp) as session,
                Session.http(mcp.url, timeout=STALL_TIMEOUT) as client,
            ):
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        cause = raised.value.__cause__
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == REQUEST_TIMEOUT
        assert held.seen[CALL] == 1

    @pytest.mark.asyncio
    async def test_a_dropped_acknowledgement_is_unavailable_and_stores_no_handle(
        self, capfire: CaptureLogfire
    ) -> None:
        cause: BaseException | None = None
        app = create_server(result_timeout_seconds=STALL_TIMEOUT).http_app(path="/mcp")
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(ToolFault(app, Fault.CUT, frozenset({PROCESS_TASK})))
            with contextlib.suppress(httpx2.RemoteProtocolError):
                async with (
                    session_on(mcp) as session,
                    Session.http(mcp.url) as client,
                ):
                    server = TaskServer(session)
                    with pytest.raises(UnavailableError) as raised:
                        _ = await server.start(client, TEXT)
                    cause = raised.value.__cause__
                    await wait_for_logs(capfire, "task created {task_id}", 1)
                    [task_id] = logged_task_ids(capfire, "task created {task_id}")
                    with pytest.raises(NotFoundError):
                        _ = await server.read(task_id)

        assert str(cause) == "Connection closed"
        assert task_reads(capfire) == []

    @pytest.mark.asyncio
    async def test_an_error_response_to_the_submission_is_unavailable(self) -> None:
        app = create_server(result_timeout_seconds=STALL_TIMEOUT).http_app(path="/mcp")
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(error_responses(app, CALL, count=1))
            async with session_on(mcp) as session, Session.http(mcp.url) as client:
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        assert isinstance(raised.value.__cause__, PROTOCOL_ERROR)
        assert str(raised.value.__cause__) == ERROR_RESPONSE_MESSAGE

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_submission_passes_unchanged(
        self,
    ) -> None:
        server = create_server(result_timeout_seconds=STALL_TIMEOUT)
        server.add_middleware(Rejecting(CALL))
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp) as session, Session.http(mcp.url) as client:
                with pytest.raises(MCP_ERROR) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        assert raised.value.code == INVALID_PARAMS

    @pytest.mark.asyncio
    async def test_a_rejected_submission_is_still_a_tool_error(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            with pytest.raises(ToolError):
                _ = await TaskServer(session).start(client, "")


class TestRead:
    @pytest.mark.asyncio
    async def test_reads_a_task_still_waiting_as_working(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            snapshot = await server.read(task_id)

        assert snapshot == Snapshot(task_id=task_id, status="working")

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_result_as_completed(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await hand_back_when_waiting(client, capfire, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_failure_as_failed_with_its_message(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await hand_back_failure_when_waiting(client, capfire, task_id, "x")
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
    async def test_a_task_the_server_forgot_is_not_found(
        self, capfire: CaptureLogfire
    ) -> None:
        started_on = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        asked = create_server()
        async with (
            Session(lambda: connect(asked), attempts=1) as session,
            connect(started_on) as client,
            ending_tasks(started_on, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            with pytest.raises(NotFoundError, match=f"task {task_id} not found"):
                _ = await server.read(task_id)

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads()
        mcp.add_middleware(rejecting)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                _ = await server.read(task_id)


GET: Final = "tasks/get"
TIMED_OUT: Final = "Request 'tasks/get' timed out"


class TestPoll:
    @pytest.mark.asyncio
    async def test_returns_the_status_and_the_servers_poll_interval(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            losses: list[Exception] = []
            task_id = await server.start(client, TEXT)
            polled = await server.poll(task_id, lost=losses.append)

        assert polled == (Snapshot(task_id=task_id, status="working"), 5.0)

    @pytest.mark.asyncio
    async def test_reports_each_loss_and_keeps_polling(self) -> None:
        losses: list[Exception] = []
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            async with (
                session_on(mcp, attempts=3, timeout=STALL_TIMEOUT) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                held.hold(GET, 1)
                async with asyncio.timeout(EVENT_TIMEOUT):
                    snapshot, _ = await server.poll(task_id, lost=losses.append)
                again, _ = await server.poll(task_id, lost=losses.append)

        assert snapshot == again == Snapshot(task_id=task_id, status="working")
        assert [str(error) for error in losses] == [TIMED_OUT]

    @pytest.mark.asyncio
    async def test_a_task_the_server_forgot_is_not_found(self) -> None:
        losses: list[Exception] = []
        async with RestartableMcpServer() as mcp:
            _ = await serve_holding(mcp)
            async with (
                session_on(mcp, attempts=3, timeout=STALL_TIMEOUT) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                await mcp.stop()
                await mcp.start()
                with pytest.raises(NotFoundError, match=f"task {task_id} not found"):
                    _ = await server.poll(task_id, lost=losses.append)

        assert losses == []

    @pytest.mark.asyncio
    async def test_gives_up_after_the_budget(self) -> None:
        losses: list[Exception] = []
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            async with (
                session_on(mcp, attempts=3, timeout=STALL_TIMEOUT) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                held.hold(GET)
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(UnavailableError, match="lost 3 times"):
                        _ = await server.poll(task_id, lost=losses.append)

        assert len(losses) == 3
        assert held.seen[GET] == 3

    @pytest.mark.asyncio
    async def test_gives_up_when_no_client_connects(self) -> None:
        losses: list[Exception] = []
        async with RestartableMcpServer() as mcp:
            _ = await serve_holding(mcp)
            async with (
                session_on(mcp, attempts=2, timeout=STALL_TIMEOUT) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                await mcp.stop()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(UnavailableError, match="could not connect"):
                        _ = await server.poll(task_id, lost=losses.append)

        assert len(losses) == 1

    @pytest.mark.asyncio
    async def test_counts_an_error_response_as_a_loss(self) -> None:
        losses: list[Exception] = []
        app = create_server(result_timeout_seconds=EVENT_TIMEOUT).http_app(path="/mcp")
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(error_responses(app, GET, count=1))
            async with (
                session_on(mcp, attempts=3) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                snapshot, _ = await server.poll(task_id, lost=losses.append)

        assert snapshot.status == "working"
        assert [str(error) for error in losses] == [ERROR_RESPONSE_MESSAGE]

    @pytest.mark.asyncio
    async def test_raises_a_servers_own_error_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        losses: list[Exception] = []
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads()
        mcp.add_middleware(rejecting)
        async with (
            Session(lambda: connect(mcp), attempts=3) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                _ = await server.poll(task_id, lost=losses.append)

        assert losses == []


class TestCancel:
    @pytest.mark.asyncio
    async def test_cancels_a_running_task(self) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await server.cancel(task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_that_ended_keeps_its_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await hand_back_when_waiting(client, capfire, task_id)
            _ = await settled(server, task_id)
            await server.cancel(task_id)
            snapshot = await server.read(task_id)

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                await TaskServer(session).cancel("nope")

        assert [
            span.name
            for span in capfire.exporter.exported_spans
            if (span.attributes or {}).get("mcp.method.name") == "tasks/cancel"
        ] == []

    @pytest.mark.asyncio
    async def test_a_task_the_server_forgot_is_not_found(
        self, capfire: CaptureLogfire
    ) -> None:
        started_on = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        asked = create_server()
        async with (
            Session(lambda: connect(asked), attempts=1) as session,
            connect(started_on) as client,
            ending_tasks(started_on, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            with pytest.raises(NotFoundError, match=f"task {task_id} not found"):
                await server.cancel(task_id)

    @pytest.mark.asyncio
    async def test_an_unanswered_cancel_is_unavailable_after_one_request(self) -> None:
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            async with (
                session_on(mcp, attempts=3, timeout=STALL_TIMEOUT) as session,
                Session.http(mcp.url) as client,
            ):
                server = TaskServer(session)
                task_id = await server.start(client, TEXT)
                held.hold("tasks/cancel")
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(UnavailableError):
                        await server.cancel(task_id)

        assert held.seen["tasks/cancel"] == 1

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(rejecting := RejectTaskReads("tasks/cancel"))
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                await server.cancel(task_id)
            rejecting.armed = False
