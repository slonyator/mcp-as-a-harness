import pytest
from logfire.testing import CaptureLogfire
from mcp.types import INVALID_PARAMS

from mcp_harness.client.gateway import START_REFUSED, StartRefusedError, TaskServer
from mcp_harness.contract import (
    ANALYZE_TEXT,
    CLAIM_WORK,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    Payload,
    Session,
    UnavailableError,
)
from mcp_harness.contract.connection import MCP_ERROR
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect, requester
from tests.spans import exception_types, logs
from tests.support.client import WARN
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import session_on
from tests.support.unreachable import REJECTED, Rejecting

CALL = "tools/call"
LIST = "tools/list"


class TestTools:
    @pytest.mark.asyncio
    async def test_lists_every_tool_with_what_it_does_and_takes(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            tools = await TaskServer(session).tools()

        [process, *_] = tools
        assert {tool.name for tool in tools} == {
            ANALYZE_TEXT,
            CLAIM_WORK,
            SUBMIT_RESULT,
            REPORT_FAILURE,
        }
        assert (process.description or "").startswith("Summarize a text")
        assert process.input_schema["required"] == ["description"]

    @pytest.mark.asyncio
    async def test_a_server_that_is_away_is_unavailable(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            await mcp.stop()
            with pytest.raises(UnavailableError):
                _ = await TaskServer(session).tools()

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_listing_is_refused(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(Rejecting(LIST))
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(StartRefusedError) as raised:
                _ = await TaskServer(session).tools()

        cause = raised.value.__cause__
        [refused] = logs(capfire, "start refused")
        assert str(raised.value) == START_REFUSED
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == INVALID_PARAMS
        assert (refused.attributes or {}).get("reason") == REJECTED
        assert (refused.attributes or {}).get("logfire.level_num") == WARN
        assert exception_types(refused) == []


class TestCall:
    @pytest.mark.asyncio
    async def test_returns_the_text_of_the_tools_answer(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                CLAIM_WORK, Payload.claim("t1", "worker")
            )

        assert answer == '{"outcome":"not_waiting"}'

    @pytest.mark.asyncio
    async def test_returns_the_refusal_of_a_worker_tool(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: requester(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                REPORT_FAILURE, Payload.fail("t1", "no")
            )

        assert answer == "report_failure is for workers only"

    @pytest.mark.asyncio
    async def test_returns_the_text_of_a_tool_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                REPORT_FAILURE, Payload.fail("t1", "no")
            )

        assert answer == "task t1 is not waiting"

    @pytest.mark.asyncio
    async def test_returns_the_message_of_a_protocol_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(Rejecting(CALL))
        async with Session(lambda: connect(mcp), attempts=1) as session:
            answer = await TaskServer(session).call(
                CLAIM_WORK, Payload.claim("t1", "worker")
            )

        assert answer == REJECTED
