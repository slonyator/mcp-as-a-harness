import asyncio
from collections.abc import Awaitable, Callable
from typing import Final

import pytest
from fastmcp import Client
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire

from mcp_harness.contract import GET_TASK, get_task_arguments
from mcp_harness.contract.connection import Session, UnavailableError
from tests.conftest import EVENT_TIMEOUT
from tests.support.dying import Mortal, Outage

GIVE_UP: Final = "could not connect to the MCP server after 3 attempts"


class Sleeps:
    def __init__(self) -> None:
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        await asyncio.sleep(0)


async def tool_names[TransportT: ClientTransport](
    client: Client[TransportT],
) -> set[str]:
    return {tool.name for tool in await client.list_tools()}


LOST: Final = "MCP events connection lost"
REOPENED: Final = "MCP events connection reopened"


def connection_logs(capfire: CaptureLogfire) -> list[tuple[str, int]]:
    return [
        (str(log.attributes["logfire.msg"]), int(log.attributes["logfire.level_num"]))
        for log in capfire.exporter.exported_spans
        if log.attributes is not None
        and log.attributes.get("logfire.msg") in {LOST, REOPENED}
    ]


async def dying_operation(
    outage: Outage, deaths: int
) -> Callable[[Client[Mortal]], Awaitable[str]]:
    seen: list[Client[Mortal]] = []

    async def operation(client: Client[Mortal]) -> str:
        seen.append(client)
        if len(seen) <= deaths:
            await outage.kill(client)
            _ = await client.list_tools()
        return "done"

    return operation


async def identity(client: Client[Mortal]) -> Client[Mortal]:
    return client


class TestHttp:
    def test_targets_the_url_with_no_session_yet(self) -> None:
        client = Session.http("http://mcp-server:8000/mcp")
        assert client.transport.url == "http://mcp-server:8000/mcp"
        assert not client.is_connected()


class TestCall:
    @pytest.mark.asyncio
    async def test_runs_the_operation_on_a_connected_client(self) -> None:
        outage = Outage()
        async with Session(outage.connect, attempts=1) as session:
            names = await session.call(tool_names)
        assert GET_TASK in names

    @pytest.mark.asyncio
    async def test_gives_up_the_first_connection_after_the_attempts(self) -> None:
        outage = Outage()
        outage.down = True
        sleeps = Sleeps()
        with pytest.raises(UnavailableError, match=GIVE_UP):
            async with Session(outage.connect, attempts=3, sleep=sleeps):
                pass
        assert len(outage.transports) == 3
        assert sleeps.seconds == [1.0, 1.0]

    @pytest.mark.asyncio
    async def test_passes_a_tool_error_on_without_rerunning(self) -> None:
        outage = Outage()

        async def unknown(client: Client[Mortal]) -> CallToolResult:
            return await client.call_tool(GET_TASK, get_task_arguments("nope"))

        async with Session(outage.connect, attempts=1) as session:
            with pytest.raises(ToolError, match="nope"):
                _ = await session.call(unknown)
        assert len(outage.transports) == 1

    @pytest.mark.asyncio
    async def test_replaces_a_lost_client_before_running(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()
        async with Session(outage.connect, attempts=1) as session:
            first = await session.call(identity)
            await outage.kill(first)
            second = await session.call(identity)
            names = await session.call(tool_names)
        assert second is not first
        assert GET_TASK in names
        assert connection_logs(capfire) == [(LOST, 13), (REOPENED, 9)]

    @pytest.mark.asyncio
    async def test_runs_an_operation_that_lost_its_client_once_more(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()
        operation = await dying_operation(outage, deaths=1)
        async with Session(outage.connect, attempts=1) as session:
            result = await session.call(operation)
        assert result == "done"
        assert len(outage.transports) == 2
        assert connection_logs(capfire) == [(LOST, 13), (REOPENED, 9)]

    @pytest.mark.asyncio
    async def test_gives_up_when_the_new_client_is_lost_too(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()
        operation = await dying_operation(outage, deaths=2)
        async with Session(outage.connect, attempts=1) as session:
            with pytest.raises(UnavailableError):
                _ = await session.call(operation)
            assert await session.call(operation) == "done"
        assert connection_logs(capfire) == [
            (LOST, 13),
            (REOPENED, 9),
            (LOST, 13),
            (REOPENED, 9),
        ]

    @pytest.mark.asyncio
    async def test_gives_up_after_the_attempts_and_tries_again_on_the_next_call(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()
        sleeps = Sleeps()
        async with Session(outage.connect, attempts=3, sleep=sleeps) as session:
            await outage.kill(await session.call(identity))
            outage.down = True
            with pytest.raises(UnavailableError, match=GIVE_UP):
                _ = await session.call(identity)
            outage.down = False
            await session.call(tool_names)
        assert sleeps.seconds == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, 13), (REOPENED, 9)]

    @pytest.mark.asyncio
    async def test_shares_one_reconnect_between_concurrent_calls(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()
        async with Session(outage.connect, attempts=1) as session:
            await outage.kill(await session.call(identity))
            first, second = await asyncio.gather(
                session.call(identity), session.call(identity)
            )
        assert first is second
        assert len(outage.transports) == 2
        assert connection_logs(capfire) == [(LOST, 13), (REOPENED, 9)]

    @pytest.mark.asyncio
    async def test_passes_on_the_error_of_a_client_that_stays_connected(
        self, capfire: CaptureLogfire
    ) -> None:
        outage = Outage()

        async def failing(_client: Client[Mortal]) -> str:
            msg = "bad operation"
            raise ValueError(msg)

        async with Session(outage.connect, attempts=1) as session:
            with pytest.raises(ValueError, match="bad operation"):
                _ = await session.call(failing)
        assert connection_logs(capfire) == []


class TestAclose:
    @pytest.mark.asyncio
    async def test_closes_a_lost_client_without_raising(self) -> None:
        outage = Outage()
        async with Session(outage.connect, attempts=1) as session:
            await outage.kill(await session.call(identity))
            await session.aclose()

    @pytest.mark.asyncio
    async def test_stops_a_reconnect_in_progress(self) -> None:
        outage = Outage()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def sleep(_seconds: float) -> None:
            entered.set()
            _ = await release.wait()

        session = Session(outage.connect, attempts=3, sleep=sleep)
        async with session:
            await outage.kill(await session.call(identity))
            outage.down = True
            waiting = asyncio.create_task(session.call(identity))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await entered.wait()
            await session.aclose()
            with pytest.raises(UnavailableError):
                await waiting
