import asyncio

import httpx2
import pytest
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire

from mcp_harness.contract.connection import (
    PROTOCOL_ERROR,
    UnavailableError,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.client import (
    INFO,
    LOST,
    REOPENED,
    WARN,
    connection_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    STALL_TIMEOUT,
    HeldSleep,
    HttpClient,
    identity,
    serve_error_responses,
    serve_stalling,
    session_on,
    stall_on,
    stop_under_open_feed,
    tool_names,
)

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


async def serve_for(case: str, mcp: RestartableMcpServer) -> None:
    """Serve what loses a request in `case`; a closed connection needs the default."""
    if case == "timeout":
        await serve_stalling(mcp)
    elif case == "error response":
        await serve_error_responses(mcp, "tools/list", count=1)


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
    async def test_marks_a_client_whose_response_was_dropped_lost(
        self, capfire: CaptureLogfire
    ) -> None:
        async def dropped(_client: HttpClient) -> str:
            msg = "dropped"
            raise httpx2.RemoteProtocolError(msg)

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            first = await session.call(identity)
            with pytest.raises(UnavailableError) as raised:
                _: str = await session.once(dropped, deadline=EVENT_TIMEOUT)
            second = await session.call(identity)
        assert isinstance(raised.value.__cause__, httpx2.RemoteProtocolError)
        assert second is not first
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_gives_up_at_its_deadline_while_a_reconnect_goes_on(
        self, capfire: CaptureLogfire
    ) -> None:
        held = HeldSleep()
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, attempts=3, sleep=held) as session,
            ):
                await stop_under_open_feed(session, mcp)
                waiting = asyncio.create_task(session.call(identity))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await held.entered.wait()
                    with pytest.raises(UnavailableError):
                        _given_up: HttpClient = await session.once(
                            identity, deadline=STALL_TIMEOUT
                        )
                    assert not held.release.is_set()
                    await mcp.start()
                    held.release.set()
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
