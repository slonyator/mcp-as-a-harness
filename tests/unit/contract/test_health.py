import asyncio
import gzip
from collections.abc import AsyncIterator

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse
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
BOUND_SECONDS = TIMEOUT_SECONDS * 5


def answering(response: Response) -> Starlette:
    async def answer(_request: Request) -> Response:
        return response

    return Starlette(routes=[Route(HEALTH_PATH, answer)])


async def trickle(_request: Request) -> Response:
    async def body() -> AsyncIterator[bytes]:
        for _ in range(40):
            await asyncio.sleep(0.05)
            yield b" "
        yield HEALTH_BODY

    return StreamingResponse(body(), media_type="application/json")


def streaming(
    body: AsyncIterator[bytes],
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> Starlette:
    async def answer(_request: Request) -> Response:
        return StreamingResponse(
            body,
            status_code=status_code,
            headers=headers,
            media_type="application/json",
        )

    return Starlette(routes=[Route(HEALTH_PATH, answer)])


async def endless_body() -> AsyncIterator[bytes]:
    yield HEALTH_BODY
    while True:
        await asyncio.sleep(0.01)
        yield b"x" * 1024


async def stalled_body() -> AsyncIterator[bytes]:
    await asyncio.sleep(BOUND_SECONDS * 100)
    yield b""


async def split_body() -> AsyncIterator[bytes]:
    yield HEALTH_BODY[:5]
    await asyncio.sleep(0.01)
    yield HEALTH_BODY[5:]


async def answer_only_without_a_query(request: Request) -> Response:
    if request.url.query:
        return Response(status_code=400)
    return Response(HEALTH_BODY, media_type="application/json")


async def answer_only_to_identity_encoding(request: Request) -> Response:
    if request.headers.get("accept-encoding") != "identity":
        return Response(status_code=400)
    return Response(HEALTH_BODY, media_type="application/json")


ENCODED_BODIES = {
    "valid": gzip.compress(HEALTH_BODY),
    "without_trailer": gzip.compress(HEALTH_BODY)[:-8],
    "trailing_garbage": gzip.compress(HEALTH_BODY) + b"garbage",
    "unexpected_second_stream": gzip.compress(HEALTH_BODY) + gzip.compress(b"x"),
}


async def answer_only_without_credentials(request: Request) -> Response:
    if "authorization" in request.headers:
        return Response(status_code=400)
    return Response(HEALTH_BODY, media_type="application/json")


class TestCheck:
    @pytest.mark.asyncio
    async def test_returns_when_the_server_answers_the_health_body(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                answering(Response(HEALTH_BODY, media_type="application/json"))
            )
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_status_is_not_200(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(answering(Response(HEALTH_BODY, status_code=503)))
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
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
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_nothing_listens_at_the_url(self) -> None:
        mcp = RestartableMcpServer()
        with pytest.raises(UnavailableError):
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_server_does_not_answer_in_time(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(Starlette(routes=[Route(HEALTH_PATH, never_answer)]))
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_bounds_the_whole_probe_by_the_timeout(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(Starlette(routes=[Route(HEALTH_PATH, trickle)]))
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_body_cannot_be_decoded(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                answering(
                    Response(
                        b"not gzip",
                        headers={"content-encoding": "gzip"},
                        media_type="application/json",
                    )
                )
            )
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_probes_the_origin_and_health_path_without_the_mcp_query(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                Starlette(routes=[Route(HEALTH_PATH, answer_only_without_a_query)])
            )
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(f"{mcp.url}?token=abc", TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_asks_for_the_identity_encoding(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                Starlette(routes=[Route(HEALTH_PATH, answer_only_to_identity_encoding)])
            )
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("encoded", ENCODED_BODIES.values(), ids=ENCODED_BODIES)
    async def test_raises_when_the_answer_is_content_encoded(
        self, encoded: bytes
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                answering(
                    Response(
                        encoded,
                        headers={"content-encoding": "gzip"},
                        media_type="application/json",
                    )
                )
            )
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_sends_no_credentials_from_the_url(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(
                Starlette(routes=[Route(HEALTH_PATH, answer_only_without_credentials)])
            )
            with_credentials = mcp.url.replace("://", "://user:pw@", 1)
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(with_credentials, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_returns_when_the_health_body_arrives_in_parts(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(streaming(split_body()))
            async with asyncio.timeout(BOUND_SECONDS):
                await Probe.check(mcp.url, TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    async def test_raises_when_the_body_is_longer_than_the_health_body(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(streaming(endless_body()))
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, BOUND_SECONDS * 10)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status_code", "headers"),
        [(503, None), (200, {"content-encoding": "gzip"})],
        ids=["status_not_200", "content_encoded"],
    )
    async def test_raises_before_reading_the_body_of_a_rejected_answer(
        self, status_code: int, headers: dict[str, str] | None
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(streaming(stalled_body(), status_code, headers))
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(BOUND_SECONDS):
                    await Probe.check(mcp.url, BOUND_SECONDS * 10)

    @pytest.mark.asyncio
    async def test_raises_when_the_url_is_malformed(self) -> None:
        with pytest.raises(UnavailableError):
            await Probe.check("http://[::1", TIMEOUT_SECONDS)
