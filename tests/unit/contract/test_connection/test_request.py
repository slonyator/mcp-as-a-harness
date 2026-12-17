import httpx2
import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    REQUEST_TIMEOUT,
)

from mcp_harness.contract.connection import (
    CLOSED_MESSAGE,
    ERROR_RESPONSE_MESSAGE,
    PROTOCOL_ERROR,
    RequestPolicy,
    Session,
    UnavailableError,
)
from tests.conftest import connect


class TestRequest:
    def test_a_disconnected_client_makes_an_unanswered_request_unavailable(
        self,
    ) -> None:
        server: FastMCP[None] = FastMCP("offline")
        client = Client(server)
        failure = RuntimeError("session closed unexpectedly")

        with pytest.raises(UnavailableError) as loss, Session.request(client):
            raise failure

        assert loss.value.__cause__ is failure

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            PROTOCOL_ERROR(-32000, CLOSED_MESSAGE),
            PROTOCOL_ERROR(REQUEST_TIMEOUT, "Request 'tools/call' timed out"),
            PROTOCOL_ERROR(INTERNAL_ERROR, ERROR_RESPONSE_MESSAGE),
            PROTOCOL_ERROR(INVALID_REQUEST, "Session terminated"),
            PROTOCOL_ERROR(METHOD_NOT_FOUND, "Not Found"),
            RuntimeError("Client failed to connect: refused"),
            RuntimeError("Failed to initialize server session"),
            httpx2.ConnectError("refused"),
            httpx2.RemoteProtocolError("dropped"),
        ],
    )
    async def test_reports_a_lost_connection(self, error: Exception) -> None:
        server: FastMCP[None] = FastMCP("online")
        async with connect(server) as client:
            with pytest.raises(UnavailableError) as loss, Session.request(client):
                raise error
        assert loss.value.__cause__ is error

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            PROTOCOL_ERROR(INVALID_PARAMS, "bad params"),
            PROTOCOL_ERROR(INTERNAL_ERROR, "internal for test"),
            PROTOCOL_ERROR(INVALID_REQUEST, "bad request for test"),
            PROTOCOL_ERROR(METHOD_NOT_FOUND, "Method not found"),
            ToolError("x"),
            RuntimeError("Invalid structured content returned by tool get_task"),
            ValueError(),
        ],
    )
    async def test_passes_through_an_answer(self, error: Exception) -> None:
        server: FastMCP[None] = FastMCP("online")
        async with connect(server) as client:
            with pytest.raises(type(error)) as answer, Session.request(client):
                raise error
        assert answer.value is error

    def test_a_submission_can_lose_its_client_with_a_local_error(self) -> None:
        server: FastMCP[None] = FastMCP("offline")
        failure = ValueError("missing reply")
        with (
            pytest.raises(UnavailableError) as loss,
            Session.request(Client(server), RequestPolicy.ANY_EXCEPTION),
        ):
            raise failure
        assert loss.value.__cause__ is failure

    @pytest.mark.asyncio
    async def test_only_protocol_errors_are_answers_during_discovery(self) -> None:
        server: FastMCP[None] = FastMCP("online")
        failure = RuntimeError("missing reply")
        async with connect(server) as client:
            with (
                pytest.raises(UnavailableError) as loss,
                Session.request(client, RequestPolicy.PROTOCOL_ANSWERS_ONLY),
            ):
                raise failure
        assert loss.value.__cause__ is failure
