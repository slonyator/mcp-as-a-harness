"""The health path and body of the MCP server, and the probe of them."""

import asyncio
from http import HTTPStatus
from typing import Final, final

import httpx2

from mcp_harness.contract.connection import UnavailableError

HEALTH_PATH: Final = "/health"
HEALTH_BODY: Final = b'{"status":"ok"}'


@final
class Probe:
    """One plain HTTP request for the health of an MCP server."""

    @staticmethod
    async def check(url: str, timeout_seconds: float) -> None:
        """Ask the server at the MCP `url` for its health once, without a retry.

        `timeout_seconds` bounds the whole exchange: connecting, sending and
        reading the answer.

        It opens no span, writes no log and does not use an MCP session.

        The probed URL is the origin of `url` plus the health path; the userinfo,
        path, query and fragment of `url` are dropped, so no credentials from
        `url` are sent.

        The request asks for the identity encoding. The answer is read as a
        stream: a status other than 200 or any other content encoding is
        unavailable before a byte of the body is read, and so is a body longer
        than the health body as soon as it passes that length, so the body
        compared is the wire body and the probe never holds more of it than
        that.

        Raises:
            UnavailableError: `url` is malformed, the exchange failed or outlasted
                `timeout_seconds`, or the answer is not a 200 with the health
                body.
        """
        try:
            health = httpx2.URL(url).copy_with(
                path=HEALTH_PATH, query=None, username=None, password=None
            )
            async with (
                asyncio.timeout(timeout_seconds),
                httpx2.AsyncClient(timeout=None) as client,
                client.stream(
                    "GET", health, headers={"Accept-Encoding": "identity"}
                ) as response,
            ):
                healthy = await Probe._is_healthy(response)
        except (httpx2.InvalidURL, httpx2.RequestError, TimeoutError) as error:
            raise UnavailableError from error
        if not healthy:
            raise UnavailableError

    @staticmethod
    async def _is_healthy(response: httpx2.Response) -> bool:
        encoding = response.headers.get("Content-Encoding", "identity")
        if (
            response.status_code != HTTPStatus.OK
            or encoding.strip().lower() != "identity"
        ):
            return False
        body = b""
        async for chunk in response.aiter_raw():
            if len(body) + len(chunk) > len(HEALTH_BODY):
                return False
            body += chunk
        return body == HEALTH_BODY
