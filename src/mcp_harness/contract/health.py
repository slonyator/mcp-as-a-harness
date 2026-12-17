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

        The request asks for the identity encoding, and an answer with any other
        content encoding is unavailable, so the body compared is the wire body.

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
            ):
                response = await client.get(
                    health, headers={"Accept-Encoding": "identity"}
                )
        except (httpx2.InvalidURL, httpx2.RequestError, TimeoutError) as error:
            raise UnavailableError from error
        encoding = response.headers.get("Content-Encoding", "identity")
        if (
            response.status_code != HTTPStatus.OK
            or encoding.strip().lower() != "identity"
            or response.content != HEALTH_BODY
        ):
            raise UnavailableError
