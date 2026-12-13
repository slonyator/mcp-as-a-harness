import httpx2
import pytest
from fastmcp.exceptions import ToolError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    REQUEST_TIMEOUT,
)

from mcp_harness.contract import is_loss
from mcp_harness.contract.connection import (
    CLOSED_MESSAGE,
    ERROR_RESPONSE_MESSAGE,
    PROTOCOL_ERROR,
)


class TestIsLoss:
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
    def test_holds_for_a_lost_connection(self, error: Exception) -> None:
        assert is_loss(error)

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
    def test_does_not_hold_for_an_answer_of_the_server(self, error: Exception) -> None:
        assert not is_loss(error)
