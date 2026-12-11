import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire
from mcp.client.extension import ClientExtension

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    FAIL_TASK,
    GET_TASK,
    PROCESS_TASK,
    connection,
)
from mcp_harness.contract.connection import (
    PROTOCOL_ERROR,
    Session,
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
    HttpClient,
    identity,
    session_on,
    stop_under_open_feed,
    tool_names,
)
from tests.support.unreachable import STALL, stalling_app

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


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
