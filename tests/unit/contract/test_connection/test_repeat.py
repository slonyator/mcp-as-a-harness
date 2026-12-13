import asyncio
from typing import Final

import pytest
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire

from mcp_harness.contract.connection import (
    ERROR_RESPONSE_MESSAGE,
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
    GIVE_UP,
    RECONNECTED_TWICE,
    STALL_TIMEOUT,
    HttpClient,
    Sleeps,
    error_responding_session,
    recording_tool_names,
    serve_stalling,
    session_on,
    stall_on,
    stop_under_open_feed,
    tool_names,
)
from tests.support.unreachable import STALL

TIMED_OUT: Final = "Request 'tools/call' timed out"


pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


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
        assert connection_logs(capfire) == RECONNECTED_TWICE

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
        async with error_responding_session("tools/list", count=1) as session:
            names = await session.repeat(recording_tool_names(runs), lost=losses.append)
        assert STALL not in names
        assert [str(error) for error in losses] == [ERROR_RESPONSE_MESSAGE]
        assert len(runs) == 2
        assert runs[1] is not runs[0]

    @pytest.mark.asyncio
    async def test_gives_up_after_as_many_error_responses_as_connect_attempts(
        self,
    ) -> None:
        losses: list[Exception] = []
        async with error_responding_session("tools/list", count=3) as session:
            with pytest.raises(UnavailableError, match="lost 3 times in a row"):
                _: set[str] = await session.repeat(tool_names, lost=losses.append)
        assert [str(error) for error in losses] == [ERROR_RESPONSE_MESSAGE] * 3
