"""The client app flushes its telemetry when it stops."""

import asyncio
import signal

import httpx2
import pytest

from tests.support.ports import free_port
from tests.support.service_process import (
    STOP_SECONDS,
    exported_before_flush,
    service_process,
    stopped,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
async def test_client_flushes_after_ending_open_sse(signum: signal.Signals) -> None:
    mcp_port, port = free_port(), free_port()
    async with (
        service_process("mcp", mcp_port),
        service_process(
            "client", port, mcp_url=f"http://127.0.0.1:{mcp_port}/mcp"
        ) as process,
        httpx2.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False
        ) as http,
        http.stream("GET", "/events") as response,
    ):
        process.send_signal(signum)
        async with asyncio.timeout(STOP_SECONDS):
            remaining = [line async for line in response.aiter_lines()]
        lines = await stopped(process)
    assert response.status_code == 200
    assert remaining == []
    assert process.returncode == 0
    records = exported_before_flush(lines)
    assert (
        sum(
            line.startswith("EXPORTED GET /events | SERVER | False | ")
            for line in records
        )
        == 1
    )
