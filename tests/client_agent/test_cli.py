import asyncio
import io
from collections.abc import AsyncIterator

import pytest

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.cli import read_lines, run_cli, serve
from mcp_harness.contract import (
    COMPLETE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    TASK_CREATED,
    TaskResult,
    complete_task_arguments,
    get_task_arguments,
    subscribe,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import REPLY, CreateTaskModel, Output
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    listen,
    tolerate_unclosed_push_stream,
    wait_until_active,
)

RESULT = TaskResult(summary="Done.", keywords=["one", "two", "three"])


async def _lines(*items: str) -> AsyncIterator[str]:
    for item in items:
        yield item


async def _descriptions(client: InMemoryClient, task_ids: list[str]) -> list[str]:
    descriptions: list[str] = []
    for task_id in task_ids:
        result = await client.call_tool(GET_TASK, get_task_arguments(task_id))
        descriptions.append(task_from_result(result).description)
    return descriptions


@pytest.mark.asyncio
async def test_cli_handles_lines_in_order_and_skips_blank_lines() -> None:
    output = Output()
    scripted = CreateTaskModel()
    with tolerate_unclosed_push_stream():
        async with connect(create_server()) as client:
            created = await listen(client, TASK_CREATED, count=2)
            agent = create_agent(client, "test")
            subscription = subscribe(client, TASK_COMPLETED)
            lines = _lines("first\n", "\n", "   \n", "  second  \n")
            with agent.override(model=scripted.model):
                await run_cli(agent, client, subscription, lines, output)
            occurrences = await asyncio.wait_for(created, EVENT_TIMEOUT)
            task_ids = [occurrence.event_id for occurrence in occurrences]
            descriptions = await _descriptions(client, task_ids)
    assert scripted.prompts == ["first", "second"]
    assert descriptions == ["first", "second"]
    assert output.getvalue() == f"{REPLY}\n{REPLY}\n"


@pytest.mark.asyncio
async def test_cli_ends_on_eof_without_input() -> None:
    output = Output()
    scripted = CreateTaskModel()
    with tolerate_unclosed_push_stream():
        async with connect(create_server()) as client:
            agent = create_agent(client, "test")
            subscription = subscribe(client, TASK_COMPLETED)
            with agent.override(model=scripted.model):
                cli = run_cli(agent, client, subscription, _lines(), output)
                await asyncio.wait_for(cli, EVENT_TIMEOUT)
    assert scripted.prompts == []
    assert output.getvalue() == ""


@pytest.mark.asyncio
async def test_listener_and_agent_share_one_session_concurrently() -> None:
    output = Output()
    with tolerate_unclosed_push_stream():
        async with connect(create_server()) as client:
            created = await listen(client, TASK_CREATED)
            subscription = subscribe(client, TASK_COMPLETED)

            async def complete_first(prompt: str) -> None:
                # Runs inside the agent's second model request, on the same session.
                if prompt == "second":
                    (occurrence,) = await asyncio.wait_for(created, EVENT_TIMEOUT)
                    arguments = complete_task_arguments(occurrence.event_id, RESULT)
                    _ = await client.call_tool(COMPLETE_TASK, arguments)
                    await output.wait_for("keywords: one, two, three")

            async def lines() -> AsyncIterator[str]:
                await wait_until_active(subscription)
                yield "first"
                yield "second"

            agent = create_agent(client, "test")
            scripted = CreateTaskModel(before_tool_call=complete_first)
            with agent.override(model=scripted.model):
                await run_cli(agent, client, subscription, lines(), output)
    shown = output.getvalue()
    assert shown.count(f"{REPLY}\n") == 2
    assert "summary: Done.\nkeywords: one, two, three\n" in shown
    assert shown.index("keywords:") < shown.rindex(REPLY)


@pytest.mark.asyncio
async def test_read_lines_yields_until_eof() -> None:
    source = io.StringIO("a\n\nb\n")
    received = [line async for line in read_lines(source.readline)]
    assert received == ["a\n", "\n", "b\n"]


@pytest.mark.asyncio
async def test_serve_runs_cli_on_connected_client() -> None:
    server = create_server()
    output = Output()
    with tolerate_unclosed_push_stream():
        async with connect(server) as observer:
            created = await listen(observer, TASK_CREATED)
            await serve(
                lambda: connect(server),
                "test",
                attempts=1,
                readline=io.StringIO("hello\n").readline,
                output=output,
            )
            (occurrence,) = await asyncio.wait_for(created, EVENT_TIMEOUT)
            task = task_from_result(
                await observer.call_tool(
                    GET_TASK, get_task_arguments(occurrence.event_id)
                )
            )
    assert task.status == "pending"
    assert output.getvalue().count("\n") == 1
