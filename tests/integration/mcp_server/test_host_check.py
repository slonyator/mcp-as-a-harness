"""The MCP server bound as in Compose checks `Host` and `Origin` too.

The app is the one the entry point serves, with the environment Compose gives
the server. Only the listening socket is a loopback test port.
"""

from ipaddress import IPv4Address
from typing import Final

import httpx2
import pytest
from fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.middleware import Middleware

from mcp_harness.mcp_server import __main__ as entry
from mcp_harness.telemetry import Service
from tests.conftest import EVENT_TIMEOUT
from tests.support.http_server import RestartableMcpServer

PING: Final = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
MCP_HEADERS: Final = {
    "content-type": "application/json",
    "accept": "application/json, text/event-stream",
}
ANSWERED_HOSTS: Final = (
    "mcp-server:8000",
    "127.0.0.1:18000",
    "localhost:8000",
    "[::1]:8000",
)
REFUSED: Final = {httpx2.codes.MISDIRECTED_REQUEST, httpx2.codes.FORBIDDEN}
FOREIGN_HOST: Final = "evil.example:8000"
FOREIGN_ORIGIN: Final = "http://evil.example"


def compose_app(monkeypatch: pytest.MonkeyPatch) -> Starlette:
    """The app the entry point serves when started with Compose's environment."""
    apps: list[Starlette] = []

    def run(
        self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
        host_origin_protection: bool,
        allowed_hosts: list[str],
    ) -> None:
        _ = (transport, host, port)
        apps.append(
            self.http_app(
                path=path,
                middleware=middleware,
                host_origin_protection=host_origin_protection,
                allowed_hosts=allowed_hosts,
            )
        )

    def configure(service: Service) -> None:
        _ = service

    monkeypatch.setenv("SERVER_HOST", str(IPv4Address(0)))
    monkeypatch.setenv("SERVER_ALLOWED_HOSTS", "mcp-server")
    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    entry.main()
    [app] = apps
    return app


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/mcp", "/health"])
async def test_a_server_bound_as_in_compose_checks_host_and_origin(
    monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    mcp = RestartableMcpServer()
    await mcp.start(compose_app(monkeypatch))
    url = mcp.url.removesuffix("/mcp") + path
    method = "POST" if path == "/mcp" else "GET"
    try:
        async with httpx2.AsyncClient(timeout=EVENT_TIMEOUT) as http:

            async def status(headers: dict[str, str]) -> int:
                response = await http.request(
                    method, url, json=PING, headers={**MCP_HEADERS, **headers}
                )
                return response.status_code

            answered = [await status({"host": host}) for host in ANSWERED_HOSTS]
            foreign_host = await status({"host": FOREIGN_HOST})
            foreign_origin = await status({"origin": FOREIGN_ORIGIN})
    finally:
        await mcp.stop()

    assert REFUSED.isdisjoint(answered)
    assert foreign_host == httpx2.codes.MISDIRECTED_REQUEST
    assert foreign_origin == httpx2.codes.FORBIDDEN
