import asyncio
from collections.abc import Sequence
from contextlib import (
    suppress,
)
from typing import Final, override

import mcp_types
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import Tool
from fastmcp_events import (
    EventSubscription,
)
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.client.extension import ClientExtension
from mcp.types import INTERNAL_ERROR

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    FAIL_TASK,
    GET_TASK,
    PROCESS_TASK,
    TASK_CREATED,
    complete_task_arguments,
    connection,
    subscribe,
)
from mcp_harness.contract.connection import (
    ERROR_RESPONSE_MESSAGE,
    PROTOCOL_ERROR,
    Loss,
    Session,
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
    created_task_id,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    POLL_SECONDS,
    HeldPosition,
    HttpClient,
    Sleeps,
    attempt_of,
    close,
    disconnected,
    drain,
    identity,
    next_id,
    record_subscribers,
    serve_stalling,
    session_on,
    stall_on,
    stop_under_open_feed,
    tool_names,
    worker,
)
from tests.support.streams import Ending, ErrorResponding, Failing, Gated, Rejecting
from tests.support.unreachable import STALL, error_responses, silent_app, stalling_app

STALL_TIMEOUT: Final = 0.2
TIMED_OUT: Final = "Request 'tools/call' timed out"
GIVE_UP: Final = "could not connect to the MCP server after 3 attempts"
SETTLE: Final = 0.1

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


async def serve_error_responses(
    mcp: RestartableMcpServer, method: str, *, count: int
) -> None:
    await mcp.stop()
    app = create_server().http_app(path="/mcp")
    await mcp.start(error_responses(app, method, count=count))


async def serve_for(case: str, mcp: RestartableMcpServer) -> None:
    """Serve what loses a request in `case`; a closed connection needs the default."""
    if case == "timeout":
        await serve_stalling(mcp)
    elif case == "error response":
        await serve_error_responses(mcp, "tools/list", count=1)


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


class TestHttp:
    @pytest.mark.asyncio
    async def test_connects_to_the_server_at_the_url_and_disconnects_on_exit(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp, Session.http(mcp.url) as client:
            connected = client.is_connected()
            names = await tool_names(client)
        assert connected
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}
        assert not client.is_connected()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("given", "expected"),
        [(STALL_TIMEOUT, (STALL_TIMEOUT, STALL_TIMEOUT)), (None, (None, None))],
    )
    async def test_gives_every_client_the_timeout_for_requests_and_handshake(
        self,
        given: float | None,
        expected: tuple[float | None, float | None],
        monkeypatch: pytest.MonkeyPatch,
        capfire: CaptureLogfire,
    ) -> None:
        built: list[tuple[float | None, float | None]] = []

        class Recording(Client[StreamableHttpTransport]):
            def __init__(
                self,
                transport: StreamableHttpTransport,
                *,
                extensions: tuple[ClientExtension, ...] = (),
                timeout: float | None = None,
                init_timeout: float | None = None,
            ) -> None:
                built.append((timeout, init_timeout))
                super().__init__(
                    transport,
                    extensions=extensions,
                    timeout=timeout,
                    init_timeout=init_timeout,
                )

        monkeypatch.setattr(connection, "Client", Recording)
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, timeout=given) as session,
            ):
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                _: HttpClient = await session.call(identity)
        assert built == [expected, expected]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_ends_an_unanswered_request_with_a_request_timeout(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(stalling_app())
            async with Session.http(mcp.url, timeout=STALL_TIMEOUT) as client:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(PROTOCOL_ERROR) as raised:
                        _ = await client.call_tool(STALL)
                still_connected = client.is_connected()
        assert str(raised.value) == "Request 'tools/call' timed out"
        assert still_connected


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
        assert connection_logs(capfire) == [
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
        ]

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

        async def operation(client: HttpClient) -> set[str]:
            runs.append(client)
            return await tool_names(client)

        async with RestartableMcpServer() as mcp:
            await serve_error_responses(mcp, "tools/list", count=1)
            async with session_on(mcp, attempts=3) as session:
                names = await session.call(operation)
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK, PROCESS_TASK, FAIL_TASK}
        assert runs[1] is not runs[0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_passes_on_a_servers_own_internal_error(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []

        async def operation(client: HttpClient) -> set[str]:
            runs.append(client)
            return await tool_names(client)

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


class TestRepeat:
    @pytest.mark.asyncio
    async def test_gives_up_after_as_many_consecutive_losses_as_connect_attempts(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        losses: list[Exception] = []

        async def operation(client: HttpClient) -> HttpClient:
            runs.append(client)
            return await stall_on(client)

        async with RestartableMcpServer() as mcp:
            await serve_stalling(mcp)
            async with session_on(mcp, attempts=3, timeout=STALL_TIMEOUT) as session:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(UnavailableError, match="lost 3 times in a row"):
                        _: HttpClient = await session.repeat(
                            operation, lost=losses.append
                        )
                    names = await session.call(tool_names)
        assert len({id(client) for client in runs}) == len(runs) == 3
        assert [str(error) for error in losses] == [TIMED_OUT] * 3
        assert STALL in names
        assert connection_logs(capfire)[:5] == [
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
            (LOST, WARN, None),
        ]

    @pytest.mark.asyncio
    async def test_gives_up_when_no_replacement_can_connect(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        losses: list[Exception] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=99)
                async with session_on(mcp, attempts=3, sleep=sleeps) as session:

                    async def operation(client: HttpClient) -> set[str]:
                        runs.append(client)
                        await stop_under_open_feed(session, mcp)
                        return await tool_names(client)

                    with pytest.raises(UnavailableError, match=GIVE_UP):
                        _: set[str] = await session.repeat(
                            operation, lost=losses.append
                        )
        assert len(runs) == 1
        assert len(losses) == 1
        assert sleeps.seconds == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None)]

    @pytest.mark.asyncio
    async def test_starts_each_call_with_the_full_budget(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        losses: list[Exception] = []

        async def operation(client: HttpClient) -> set[str]:
            runs.append(client)
            if len(runs) % 2:
                _ = await stall_on(client)
            return await tool_names(client)

        async with RestartableMcpServer() as mcp:
            await serve_stalling(mcp)
            async with session_on(mcp, attempts=2, timeout=STALL_TIMEOUT) as session:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _first = await session.repeat(operation, lost=losses.append)
                    _second = await session.repeat(operation, lost=losses.append)
        assert len(runs) == 4
        assert len(losses) == 2
        assert connection_logs(capfire) == [
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error", [ToolError("bad"), PROTOCOL_ERROR(-32602, "Task nope not found")]
    )
    async def test_passes_a_server_answer_on_without_rerunning(
        self, error: Exception, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        losses: list[Exception] = []

        async def failing(client: HttpClient) -> str:
            runs.append(client)
            raise error

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(type(error), match=str(error)):
                _: str = await session.repeat(failing, lost=losses.append)
        assert len(runs) == 1
        assert losses == []
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_counts_an_error_response_as_a_loss(self) -> None:
        runs: list[HttpClient] = []
        losses: list[Exception] = []

        async def operation(client: HttpClient) -> set[str]:
            runs.append(client)
            return await tool_names(client)

        async with RestartableMcpServer() as mcp:
            await serve_error_responses(mcp, "tools/list", count=1)
            async with session_on(mcp, attempts=3) as session:
                names = await session.repeat(operation, lost=losses.append)
        assert STALL not in names
        assert [str(error) for error in losses] == [ERROR_RESPONSE_MESSAGE]
        assert len(runs) == 2
        assert runs[1] is not runs[0]

    @pytest.mark.asyncio
    async def test_gives_up_after_as_many_error_responses_as_connect_attempts(
        self,
    ) -> None:
        losses: list[Exception] = []
        async with RestartableMcpServer() as mcp:
            await serve_error_responses(mcp, "tools/list", count=3)
            async with session_on(mcp, attempts=3) as session:
                with pytest.raises(UnavailableError, match="lost 3 times in a row"):
                    _: set[str] = await session.repeat(tool_names, lost=losses.append)
        assert [str(error) for error in losses] == [ERROR_RESPONSE_MESSAGE] * 3


class TestOnce:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            ToolError("nope"),
            PROTOCOL_ERROR(-32602, "Task nope not found"),
            TimeoutError("own"),
        ],
    )
    async def test_passes_a_server_answer_on(
        self, error: Exception, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []

        async def failing(client: HttpClient) -> str:
            runs.append(client)
            raise error

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(type(error), match=str(error)):
                _: str = await session.once(failing, deadline=EVENT_TIMEOUT)
        assert len(runs) == 1
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("case", ["timeout", "closed", "error response"])
    async def test_marks_a_lost_client_and_gives_up_without_rerunning(
        self, case: str, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                await serve_for(case, mcp)
                async with session_on(mcp, timeout=STALL_TIMEOUT) as session:

                    async def operation(client: HttpClient) -> set[str]:
                        runs.append(client)
                        if case == "timeout":
                            _ = await stall_on(client)
                        elif case == "closed":
                            await stop_under_open_feed(session, mcp)
                            await mcp.start()
                        return await tool_names(client)

                    first = await session.call(identity)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        with pytest.raises(UnavailableError) as raised:
                            _: set[str] = await session.once(
                                operation, deadline=EVENT_TIMEOUT
                            )
                    marked = connection_logs(capfire)
                    second = await session.call(identity)
        assert raised.value.__cause__ is not None
        assert len(runs) == 1
        assert marked == [(LOST, WARN, None)]
        assert second is not first
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_gives_up_at_its_deadline_while_a_reconnect_goes_on(
        self, capfire: CaptureLogfire
    ) -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def gate(_seconds: float) -> None:
            entered.set()
            _ = await release.wait()

        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, attempts=3, sleep=gate) as session,
            ):
                await stop_under_open_feed(session, mcp)
                waiting = asyncio.create_task(session.call(identity))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await entered.wait()
                    with pytest.raises(UnavailableError):
                        _given_up: HttpClient = await session.once(
                            identity, deadline=STALL_TIMEOUT
                        )
                    assert not release.is_set()
                    await mcp.start()
                    release.set()
                    reconnected = await waiting
                reconnected_connected = reconnected.is_connected()
        assert reconnected_connected
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 2)]

    @pytest.mark.asyncio
    async def test_gives_up_at_its_deadline_without_marking_a_running_client_lost(
        self, capfire: CaptureLogfire
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await serve_stalling(mcp)
            async with session_on(mcp) as session:
                first = await session.call(identity)
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(UnavailableError):
                        _: HttpClient = await session.once(
                            stall_on, deadline=STALL_TIMEOUT
                        )
                    second = await session.call(identity)
        assert second is first
        assert connection_logs(capfire) == []


class TestAclose:
    @pytest.mark.asyncio
    async def test_closes_a_lost_client_without_raising(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)
                await session.aclose()

    @pytest.mark.asyncio
    async def test_stops_a_reconnect_in_progress(self) -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def sleep(_seconds: float) -> None:
            entered.set()
            _ = await release.wait()

        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                session = session_on(mcp, attempts=3, sleep=sleep)
                async with session:
                    await stop_under_open_feed(session, mcp)
                    waiting = asyncio.create_task(session.call(identity))
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await entered.wait()
                    await session.aclose()
                    with pytest.raises(UnavailableError):
                        await waiting


class TestFollow:
    @pytest.mark.asyncio
    async def test_delivers_only_events_after_the_call(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                _ = await created_task_id(other, "Before.")
                occurrences = aiter(await session.follow(TASK_CREATED))
                after = await created_task_id(other, "After.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == after

    @pytest.mark.asyncio
    async def test_resumes_after_a_lost_server(self, capfire: CaptureLogfire) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=1)
                async with session_on(mcp, attempts=2, sleep=sleeps) as session:
                    occurrences = aiter(await session.follow(TASK_CREATED))
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await created_task_id(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after
        assert sleeps.seconds == [1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 2)]

    @pytest.mark.asyncio
    async def test_retries_every_interval_while_the_server_stays_away(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=3)
                async with session_on(mcp, sleep=sleeps) as session:
                    feed = await session.follow(TASK_CREATED, on_loss="retry")
                    occurrences = aiter(feed)
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await created_task_id(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after
        assert sleeps.seconds == [1.0, 1.0, 1.0]

    @pytest.mark.asyncio
    async def test_raises_when_unreachable_and_continues_from_the_cursor(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED)
                waiting = asyncio.create_task(next_id(aiter(feed)))
                await asyncio.sleep(POLL_SECONDS)
                await mcp.stop()
                with pytest.raises(UnavailableError):
                    _ = await waiting
                await mcp.start()
                async with worker(mcp) as other:
                    again = aiter(feed)
                    waiting = asyncio.create_task(next_id(again))
                    await asyncio.sleep(POLL_SECONDS)
                    after = await created_task_id(other, "After.")
                    received = await waiting
                await close(again)
        assert received == after

    @pytest.mark.asyncio
    async def test_ends_when_the_server_is_lost_and_the_loss_is_to_end(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)

    @pytest.mark.asyncio
    async def test_ends_when_its_server_is_lost_before_the_first_subscription(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED, on_loss="end")
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))
        assert REOPENED not in {name for name, _, _ in connection_logs(capfire)}

    @pytest.mark.asyncio
    async def test_ends_when_its_client_is_replaced_while_the_position_is_pending(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        subscribed = record_subscribers(monkeypatch)
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                held = HeldPosition(mcp, monkeypatch)
                async with Session(held.connect, attempts=1) as session:
                    following = asyncio.create_task(
                        session.follow(TASK_CREATED, on_loss="end")
                    )
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await held.answered.wait()
                    await stop_under_open_feed(session, mcp)
                    await mcp.start()
                    replacement = await session.call(identity)
                    held.release.set()
                    feed = await following
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        await drain(aiter(feed))
        assert replacement is not held.clients[0]
        assert subscribed == [held.clients[0]]

    @pytest.mark.asyncio
    async def test_continues_from_a_given_cursor(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                start = (await session.follow(TASK_CREATED)).cursor
                missed = await created_task_id(other, "Missed.")
                feed = await session.follow(TASK_CREATED, cursor=start)
                occurrences = aiter(feed)
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == missed

    @pytest.mark.parametrize("stream", [Ending, Failing])
    @pytest.mark.asyncio
    async def test_resumes_from_the_cursor_when_its_stream_drops_while_connected(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capfire: CaptureLogfire,
        stream: type[Ending[StreamableHttpTransport]],
    ) -> None:
        dropped: list[Ending[StreamableHttpTransport]] = []

        def drop_first(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Ending[StreamableHttpTransport]:
            if dropped:
                return subscribe(client, event_type, cursor=cursor)
            dropped.append(stream(client, event_type, cursor=cursor))
            return dropped[0]

        monkeypatch.setattr(connection, "subscribe", drop_first)
        pauses: list[float] = []

        async def pause(seconds: float) -> None:
            pauses.append(seconds)

        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, sleep=pause) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                occurrences = aiter(feed)
                waiting = asyncio.create_task(next_id(occurrences))
                await asyncio.sleep(POLL_SECONDS)
                after = await created_task_id(other, "After.")
                received = await waiting
                await close(occurrences)
        [resubscribed] = logs(capfire, "resubscribing to {event_type} from {cursor}")
        failures = logs(capfire, "event stream failed {event_type}")
        assert received == after
        assert pauses == [connection.RETRY_INTERVAL_SECONDS]
        assert resubscribed.attributes is not None
        assert resubscribed.attributes["cursor"] == dropped[0].cursor
        assert resubscribed.attributes["event_type"] == TASK_CREATED
        assert len(failures) == (1 if stream is Failing else 0)

    @pytest.mark.parametrize("on_loss", ["end", "retry"])
    @pytest.mark.parametrize("stream", [Ending, Failing])
    @pytest.mark.asyncio
    async def test_passes_a_dropped_stream_on_unless_the_loss_is_to_resume(
        self,
        monkeypatch: pytest.MonkeyPatch,
        stream: type[Ending[StreamableHttpTransport]],
        on_loss: Loss,
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", stream)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            if stream is Failing:
                with pytest.raises(RuntimeError, match="stream dropped"):
                    await drain(aiter(feed))
            else:
                await drain(aiter(feed))

    @pytest.mark.parametrize("on_loss", ["end", "resume", "retry"])
    @pytest.mark.asyncio
    async def test_raises_a_protocol_error_of_its_stream_on_a_connected_client(
        self, monkeypatch: pytest.MonkeyPatch, on_loss: Loss
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", Rejecting)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            with pytest.raises(
                connection.PROTOCOL_ERROR, match="events/stream rejected"
            ):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))

    @pytest.mark.parametrize("on_loss", ["resume", "end"])
    @pytest.mark.asyncio
    async def test_raises_an_error_response_on_its_stream(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire, on_loss: Loss
    ) -> None:
        subscribed: list[HttpClient] = []

        def answered_with_an_error_response(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> ErrorResponding[StreamableHttpTransport]:
            subscribed.append(client)
            return ErrorResponding(client, event_type, cursor=cursor)

        monkeypatch.setattr(connection, "subscribe", answered_with_an_error_response)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            first = await session.call(identity)
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            with pytest.raises(PROTOCOL_ERROR, match=ERROR_RESPONSE_MESSAGE):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))
            current = await session.call(identity)
        assert len(subscribed) == 1
        assert connection_logs(capfire) == []
        assert current is first

    @pytest.mark.asyncio
    async def test_ends_when_its_stream_fails_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:

        def failing_after_loss(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Failing[StreamableHttpTransport]:
            monkeypatch.setattr(client, "is_connected", disconnected)
            return Failing(client, event_type, cursor=cursor)

        monkeypatch.setattr(connection, "subscribe", failing_after_loss)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss="end")
            await drain(aiter(feed))
        assert connection_logs(capfire) == [(LOST, WARN, None)]


class TestWaitActive:
    @pytest.mark.asyncio
    async def test_returns_once_the_server_has_activated_the_stream(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED)
                occurrences = aiter(feed)
                waiting = asyncio.create_task(next_id(occurrences))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await feed.wait_active()
                _ = waiting.cancel()
                with suppress(asyncio.CancelledError):
                    await waiting
                await close(occurrences)

    @pytest.mark.asyncio
    async def test_waits_for_the_replacement_of_a_stream_that_ended(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Nothing waits until the first stream, once active, has ended."""
        streams: asyncio.Queue[Gated[StreamableHttpTransport]] = asyncio.Queue()

        def gated(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Gated[StreamableHttpTransport]:
            stream = Gated(client, event_type, cursor=cursor)
            streams.put_nowait(stream)
            return stream

        monkeypatch.setattr(connection, "subscribe", gated)
        pausing = asyncio.Event()
        resume = asyncio.Event()

        async def pause(_seconds: float) -> None:
            pausing.set()
            _ = await resume.wait()

        async with (
            RestartableMcpServer() as mcp,
            session_on(mcp, sleep=pause) as session,
        ):
            feed = await session.follow(TASK_CREATED)
            draining = asyncio.create_task(drain(aiter(feed)))
            async with asyncio.timeout(EVENT_TIMEOUT):
                first = await streams.get()
                _ = await first.started.wait()
                first.gate.set()
                first.end.set()
                _ = await pausing.wait()
            waiting = asyncio.create_task(feed.wait_active())
            during_pause, _pending = await asyncio.wait([waiting], timeout=SETTLE)
            resume.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                replacement = await streams.get()
                _ = await replacement.started.wait()
            before_active, _pending = await asyncio.wait([waiting], timeout=SETTLE)
            replacement.gate.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                await waiting
            _ = draining.cancel()
            with suppress(asyncio.CancelledError):
                await draining
        assert not during_pause
        assert not before_active

    @pytest.mark.asyncio
    async def test_waits_while_the_stream_is_not_iterated(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED)
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(POLL_SECONDS):
                    await feed.wait_active()


class TestCursor:
    @pytest.mark.asyncio
    async def test_moves_with_the_delivered_occurrences(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                start = feed.cursor
                occurrences = aiter(feed)
                done = await created_task_id(other, "One.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == done
        assert start is not None
        assert feed.cursor not in {None, start}

    @pytest.mark.asyncio
    async def test_is_at_the_last_occurrence_as_soon_as_the_feed_is_closed(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                start = feed.cursor
                occurrences = aiter(feed)
                _ = await created_task_id(other, "One.")
                _ = await next_id(occurrences)
                await close(occurrences)
                closed_at = feed.cursor
        assert start is not None
        assert closed_at not in {None, start}
