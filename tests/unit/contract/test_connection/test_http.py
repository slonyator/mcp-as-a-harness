import asyncio
from typing import Final

import pytest

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    REVISE_TASK,
)
from mcp_harness.contract.connection import (
    PROTOCOL_ERROR,
    Session,
)
from tests.conftest import EVENT_TIMEOUT
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import (
    STALL_TIMEOUT,
    tool_names,
)
from tests.support.unreachable import STALL, stalling_app

LIST_TOOLS: Final = "tools/list"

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
        assert names == {COMPLETE_TASK, PROCESS_TASK, REVISE_TASK, FAIL_TASK}
        assert not client.is_connected()

    @pytest.mark.asyncio
    async def test_waits_for_an_answer_without_a_timeout(self) -> None:
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            held.hold(LIST_TOOLS)
            async with Session.http(mcp.url) as client:
                listing = asyncio.create_task(tool_names(client))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await held.held.wait()
                await asyncio.sleep(2 * STALL_TIMEOUT)
                held.release()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    names = await listing
        assert names == {COMPLETE_TASK, PROCESS_TASK, REVISE_TASK, FAIL_TASK}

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
