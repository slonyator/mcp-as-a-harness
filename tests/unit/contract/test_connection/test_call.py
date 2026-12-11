import asyncio
from collections.abc import Sequence
from typing import override

import mcp_types
import pytest
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import Tool
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    FAIL_TASK,
    GET_TASK,
    PROCESS_TASK,
    complete_task_arguments,
    connection,
)
from mcp_harness.contract.connection import (
    UnavailableError,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.support.client import (
    INFO,
    LOST,
    REOPENED,
    RESULT,
    WARN,
    connection_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    GIVE_UP,
    RECONNECTED_TWICE,
    STALL_TIMEOUT,
    HttpClient,
    Sleeps,
    attempt_of,
    error_responding_session,
    identity,
    recording_tool_names,
    serve_stalling,
    session_on,
    stall_on,
    stop_under_open_feed,
    tool_names,
)
from tests.support.unreachable import STALL, silent_app

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


class InternalError(Middleware):
    """Answer every `tools/list` with the server's own -32603."""

    @override
    async def on_list_tools(
        self,
        context: MiddlewareContext[mcp_types.ListToolsRequest],
        call_next: CallNext[mcp_types.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        _ = (context, call_next)
        raise MCPError(INTERNAL_ERROR, "internal for test")


class TestCall:
    @pytest.mark.asyncio
    async def test_runs_the_operation_on_a_connected_client(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            names = await session.call(tool_names)
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}

    @pytest.mark.asyncio
    async def test_gives_up_the_first_connection_after_the_attempts(
        self, capfire: CaptureLogfire
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            sleeps = Sleeps(mcp, starts_at=99)
            with pytest.raises(UnavailableError, match=GIVE_UP):
                async with session_on(mcp, attempts=3, sleep=sleeps):
                    pass
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert sleeps.seconds == [1.0, 1.0]
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN), (3, WARN)]

    @pytest.mark.asyncio
    async def test_passes_a_tool_error_on_without_rerunning(
        self, capfire: CaptureLogfire
    ) -> None:
        async def unknown(client: HttpClient) -> str:
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments("nope", RESULT)
            )
            return "found"

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(ToolError, match="nope"):
                _: str = await session.call(unknown)
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_replaces_a_lost_client_before_running(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                first = await session.call(identity)
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                second = await session.call(identity)
                names = await session.call(tool_names)
        assert second is not first
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_runs_an_operation_that_lost_its_client_once_more(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def dying(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) == 1:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    return "done"

                result = await session.call(dying)
        assert result == "done"
        assert runs[0] is not runs[1]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_gives_up_when_the_new_client_is_lost_too(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def dying(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) <= 2:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    return "done"

                with pytest.raises(UnavailableError):
                    _: str = await session.call(dying)
                result = await session.call(dying)
        assert result == "done"
        assert connection_logs(capfire) == RECONNECTED_TWICE

    @pytest.mark.asyncio
    async def test_gives_up_after_the_attempts_and_tries_again_on_the_next_call(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=99)
                async with session_on(mcp, attempts=3, sleep=sleeps) as session:
                    await stop_under_open_feed(session, mcp)
                    with pytest.raises(UnavailableError, match=GIVE_UP):
                        _: HttpClient = await session.call(identity)
                    await mcp.start()
                    names = await session.call(tool_names)
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}
        assert sleeps.seconds == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_shares_one_reconnect_between_concurrent_calls(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                first, second = await asyncio.gather(
                    session.call(identity), session.call(identity)
                )
        assert first is second
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [ValueError("bad"), ToolError("bad")])
    async def test_passes_on_the_error_of_the_rerun(
        self, error: Exception, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def failing(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) == 1:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    raise error

                with pytest.raises(type(error), match="bad"):
                    _: str = await session.call(failing)
        assert len(runs) == 2
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_passes_on_the_error_of_a_client_that_stays_connected(
        self, capfire: CaptureLogfire
    ) -> None:
        async def failing(_client: HttpClient) -> str:
            msg = "bad operation"
            raise ValueError(msg)

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(ValueError, match="bad operation"):
                _: str = await session.call(failing)
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_counts_an_unanswered_handshake_as_a_failed_attempt(
        self, capfire: CaptureLogfire
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(silent_app())
            sleeps = Sleeps(mcp, starts_at=99)
            async with asyncio.timeout(EVENT_TIMEOUT):
                with pytest.raises(UnavailableError, match=GIVE_UP):
                    async with session_on(
                        mcp, attempts=3, sleep=sleeps, timeout=STALL_TIMEOUT
                    ):
                        pass
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert sleeps.seconds == [1.0, 1.0]
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN), (3, WARN)]

    @pytest.mark.asyncio
    async def test_gives_up_a_reconnect_whose_handshakes_go_unanswered(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=99)
                async with session_on(
                    mcp, attempts=2, sleep=sleeps, timeout=STALL_TIMEOUT
                ) as session:
                    await stop_under_open_feed(session, mcp)
                    await mcp.start(silent_app())
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        with pytest.raises(UnavailableError, match="after 2 attempts"):
                            _: HttpClient = await session.call(identity)
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN)]
        assert connection_logs(capfire) == [(LOST, WARN, None)]

    @pytest.mark.asyncio
    async def test_replaces_a_client_whose_request_timed_out(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []

        async def operation(client: HttpClient) -> set[str]:
            runs.append(client)
            if len(runs) == 1:
                _ = await stall_on(client)
            return await tool_names(client)

        async with RestartableMcpServer() as mcp:
            await serve_stalling(mcp)
            async with session_on(mcp, timeout=STALL_TIMEOUT) as session:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    names = await session.call(operation)
                replacement_connected = runs[1].is_connected()
        assert STALL in names
        assert runs[1] is not runs[0]
        assert replacement_connected
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_replaces_a_client_answered_with_an_error_response(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        async with error_responding_session("tools/list", count=1) as session:
            names = await session.call(recording_tool_names(runs))
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}
        assert runs[1] is not runs[0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_passes_on_a_servers_own_internal_error(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        operation = recording_tool_names(runs)
        server = create_server()
        server.add_middleware(InternalError())
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp, attempts=3) as session:
                with pytest.raises(
                    connection.MCP_ERROR, match="internal for test"
                ) as raised:
                    _: set[str] = await session.call(operation)
        assert raised.value.code == INTERNAL_ERROR
        assert len(runs) == 1
        assert connection_logs(capfire) == []
