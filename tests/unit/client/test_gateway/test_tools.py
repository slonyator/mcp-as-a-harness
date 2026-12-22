import pytest

from mcp_harness.client.gateway import TaskServer
from mcp_harness.contract import (
    CLAIM_TASK,
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    Payload,
    Session,
    UnavailableError,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import session_on
from tests.support.unreachable import REJECTED, Rejecting

CALL = "tools/call"


class TestTools:
    @pytest.mark.asyncio
    async def test_lists_every_tool_with_what_it_does_and_takes(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            tools = await TaskServer(session).tools()

        [process, *_] = tools
        assert [tool.name for tool in tools] == [
            PROCESS_TASK,
            CLAIM_TASK,
            COMPLETE_TASK,
            FAIL_TASK,
        ]
        assert (process.description or "").startswith("Summarize a text")
        assert process.input_schema["required"] == ["description"]

    @pytest.mark.asyncio
    async def test_a_server_that_is_away_is_unavailable(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            await mcp.stop()
            with pytest.raises(UnavailableError):
                _ = await TaskServer(session).tools()


class TestCall:
    @pytest.mark.asyncio
    async def test_returns_the_text_of_the_tools_answer(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                CLAIM_TASK, Payload.claim("t1", "worker")
            )

        assert answer == '{"outcome":"not_waiting"}'

    @pytest.mark.asyncio
    async def test_returns_the_text_of_a_tool_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(FAIL_TASK, Payload.fail("t1", "no"))

        assert answer == "task t1 is not waiting"

    @pytest.mark.asyncio
    async def test_returns_the_message_of_a_protocol_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(Rejecting(CALL))
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                CLAIM_TASK, Payload.claim("t1", "worker")
            )

        assert answer == REJECTED
