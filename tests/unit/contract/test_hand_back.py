import asyncio
from typing import final, override

import pytest
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp.types import CallToolRequestParams
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import COMPLETE_TASK, FAIL_TASK, Delivery, Refusal, TaskResult
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])


async def complete(client: InMemoryClient, seconds: float) -> Delivery:
    return await Delivery.complete(client, "a1", "w1", RESULT, seconds=seconds)


async def fail(client: InMemoryClient, seconds: float) -> Delivery:
    return await Delivery.fail(client, "a1", "w1", "it broke", seconds=seconds)


class _Call(BaseModel):
    name: str
    arguments: dict[str, JsonValue]


@final
class Answering(Middleware):
    """Answer each hand-back call with an error text or success, recording it."""

    def __init__(self, text: str | None, *, stall: float = 0.0) -> None:
        self.received: list[tuple[str, dict[str, JsonValue]]] = []
        self._text = text
        self._stall = stall

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        arguments = _Call.model_validate(context.message, from_attributes=True)
        self.received.append((arguments.name, arguments.arguments))
        await asyncio.sleep(self._stall)
        return ToolResult(content=self._text or "ok", is_error=self._text is not None)


def server_answering(
    text: str | None, *, stall: float = 0.0
) -> tuple[FastMCP[None], Answering]:
    answering = Answering(text, stall=stall)
    server = Instance.create()
    server.add_middleware(answering)
    return server, answering


class TestComplete:
    @pytest.mark.asyncio
    async def test_sends_the_result_and_claimant_to_complete_task(self) -> None:
        server, received = server_answering(None)
        async with connect(server) as client:
            delivery = await complete(client, EVENT_TIMEOUT)

        assert delivery == Delivery(outcome="accepted")
        assert received.received == [
            (
                COMPLETE_TASK,
                {
                    "task_id": "a1",
                    "result": {"summary": "One sentence.", "keywords": ["a", "b", "c"]},
                    "claimant": "w1",
                },
            )
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal", Refusal)
    async def test_a_refusal_of_the_task_is_refused_with_its_text(
        self, refusal: Refusal
    ) -> None:
        server, _ = server_answering(refusal.text("a1"))
        async with connect(server) as client:
            delivery = await complete(client, EVENT_TIMEOUT)

        assert delivery == Delivery(outcome="refused", reason=refusal.text("a1"))

    @pytest.mark.asyncio
    async def test_any_other_tool_error_is_errored_with_its_text(self) -> None:
        server, _ = server_answering("boom")
        async with connect(server) as client:
            delivery = await complete(client, EVENT_TIMEOUT)

        assert delivery.outcome == "errored"
        assert "boom" in delivery.reason

    @pytest.mark.asyncio
    async def test_a_refusal_of_another_task_is_errored(self) -> None:
        server, _ = server_answering(Refusal.NOT_WAITING.text("b2"))
        async with connect(server) as client:
            delivery = await complete(client, EVENT_TIMEOUT)

        assert delivery.outcome == "errored"

    @pytest.mark.asyncio
    async def test_an_answer_that_runs_out_of_time_is_lost(self) -> None:
        server, _ = server_answering(None, stall=EVENT_TIMEOUT)
        async with connect(server) as client:
            delivery = await complete(client, 0.05)

        assert delivery.outcome == "lost"
        assert delivery.reason


class TestFail:
    @pytest.mark.asyncio
    async def test_sends_the_message_and_claimant_to_fail_task(self) -> None:
        server, received = server_answering(None)
        async with connect(server) as client:
            delivery = await fail(client, EVENT_TIMEOUT)

        assert delivery == Delivery(outcome="accepted")
        assert received.received == [
            (FAIL_TASK, {"task_id": "a1", "message": "it broke", "claimant": "w1"})
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal", Refusal)
    async def test_a_refusal_of_the_task_is_refused_with_its_text(
        self, refusal: Refusal
    ) -> None:
        server, _ = server_answering(refusal.text("a1"))
        async with connect(server) as client:
            delivery = await fail(client, EVENT_TIMEOUT)

        assert delivery == Delivery(outcome="refused", reason=refusal.text("a1"))

    @pytest.mark.asyncio
    async def test_any_other_tool_error_is_errored_with_its_text(self) -> None:
        server, _ = server_answering("boom")
        async with connect(server) as client:
            delivery = await fail(client, EVENT_TIMEOUT)

        assert delivery.outcome == "errored"
        assert "boom" in delivery.reason

    @pytest.mark.asyncio
    async def test_a_refusal_of_another_task_is_errored(self) -> None:
        server, _ = server_answering(Refusal.NOT_WAITING.text("b2"))
        async with connect(server) as client:
            delivery = await fail(client, EVENT_TIMEOUT)

        assert delivery.outcome == "errored"

    @pytest.mark.asyncio
    async def test_an_answer_that_runs_out_of_time_is_lost(self) -> None:
        server, _ = server_answering(None, stall=EVENT_TIMEOUT)
        async with connect(server) as client:
            delivery = await fail(client, 0.05)

        assert delivery.outcome == "lost"
        assert delivery.reason
