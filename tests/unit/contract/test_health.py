import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from mcp_harness.contract import (
    HEALTH_BODY,
    HEALTH_PATH,
    Probe,
    UnavailableError,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.unreachable import never_answer

TIMEOUT_SECONDS = 0.2


def answering(response: Response) -> Starlette:
    async def answer(_request: Request) -> Response:
        return response

    return Starlette(routes=[Route(HEALTH_PATH, answer)])


class TestCheck:
    def test_the_health_path_and_body_are_the_wire_names(self) -> None:
        assert HEALTH_PATH == "/health"
        assert HEALTH_BODY == b'{"status":"ok"}'

    @pytest.mark.asyncio
    async def test_returns_when_the_server_answers_the_health_body(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                answering(Response(HEALTH_BODY, media_type="application/json"))
            )
            await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_status_is_not_200(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(answering(Response(HEALTH_BODY, status_code=503)))
            with pytest.raises(UnavailableError):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_body_is_not_the_health_body(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                answering(
                    Response(b'{"status":"starting"}', media_type="application/json")
                )
            )
            with pytest.raises(UnavailableError):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_nothing_listens_at_the_url(self) -> None:
        mcp = RestartableMcpServer()
        with pytest.raises(UnavailableError):
            await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_server_does_not_answer_in_time(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(Starlette(routes=[Route(HEALTH_PATH, never_answer)]))
            with pytest.raises(UnavailableError):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)
