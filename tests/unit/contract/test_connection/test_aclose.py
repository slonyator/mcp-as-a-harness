import asyncio

import pytest

from mcp_harness.contract.connection import (
    UnavailableError,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    HeldSleep,
    identity,
    session_on,
    stop_under_open_feed,
)

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


class TestAclose:
    @pytest.mark.asyncio
    async def test_closes_a_lost_client_without_raising(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)
                await session.aclose()

    @pytest.mark.asyncio
    async def test_stops_a_reconnect_in_progress(self) -> None:
        held = HeldSleep()
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                session = session_on(mcp, attempts=3, sleep=held)
                async with session:
                    await stop_under_open_feed(session, mcp)
                    waiting = asyncio.create_task(session.call(identity))
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await held.entered.wait()
                    await session.aclose()
                    with pytest.raises(UnavailableError):
                        await waiting
