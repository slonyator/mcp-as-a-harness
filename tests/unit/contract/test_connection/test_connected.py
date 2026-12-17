from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest

from mcp_harness.contract import Session, UnavailableError


class TestConnected:
    @pytest.mark.asyncio
    async def test_a_failed_handshake_is_unavailable(self) -> None:
        failure = RuntimeError("handshake failed")

        @asynccontextmanager
        async def connection(error: Exception | None) -> AsyncGenerator[None]:
            if error is not None:
                raise error
            yield

        with pytest.raises(UnavailableError) as loss:
            async with Session.connected(connection(failure)):
                pytest.fail("entered after failed handshake")
        assert loss.value.__cause__ is failure

    @pytest.mark.asyncio
    async def test_a_loss_on_exit_preserves_the_body_error(self) -> None:
        failure = RuntimeError("model failed")

        @asynccontextmanager
        async def connection() -> AsyncGenerator[None]:
            yield
            msg = "connection closed"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError) as raised:
            async with Session.connected(connection()):
                raise failure
        assert raised.value is failure
