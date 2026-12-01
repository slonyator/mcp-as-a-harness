from collections.abc import AsyncIterator

import pytest
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.cli import run_cli
from mcp_harness.client_agent.listener import format_result
from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    TASK_COMPLETED,
    Task,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    subscribe,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import Output
from tests.conftest import (
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
    wait_until_active,
)

RESULT = TaskResult(summary="One sentence.", keywords=["alpha", "beta", "gamma"])


def _expected(task: Task) -> str:
    return (
        f"task {task.task_id} completed\n"
        "summary: One sentence.\n"
        "keywords: alpha, beta, gamma\n"
    )


async def _create_and_complete(client: InMemoryClient, description: str) -> Task:
    created = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    arguments = complete_task_arguments(created.task_id, RESULT)
    return task_from_result(await client.call_tool(COMPLETE_TASK, arguments))


async def _display_one_completion(
    server: FastMCP[None], listening: InMemoryClient, completing: InMemoryClient
) -> tuple[Task, str]:
    output = Output()
    subscription = subscribe(listening, TASK_COMPLETED)
    completed: list[Task] = []

    async def lines() -> AsyncIterator[str]:
        await wait_until_active(subscription)
        completed.append(await _create_and_complete(completing, "Some text."))
        await output.wait_for("keywords:")
        yield "\n"  # a blank line creates nothing; then EOF

    agent = create_agent(server, "test")
    await run_cli(agent, listening, subscription, lines(), output)
    return completed[0], output.getvalue()


@pytest.mark.asyncio
async def test_completion_is_fetched_logged_and_displayed(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    with tolerate_unclosed_push_stream():
        async with connect(server) as client:
            task, shown = await _display_one_completion(server, client, client)
    assert shown == _expected(task)
    logs = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == "task result {task_id}"
    ]
    assert len(logs) == 1
    assert logs[0].attributes is not None
    assert logs[0].attributes["task_id"] == task.task_id
    assert logs[0].attributes["logfire.msg"] == f"task result {task.task_id}"


@pytest.mark.asyncio
async def test_displays_completion_of_task_created_elsewhere() -> None:
    server = create_server()
    with tolerate_unclosed_push_stream():
        async with connect(server) as listening, connect(server) as other:
            task, shown = await _display_one_completion(server, listening, other)
    assert shown == _expected(task)


def test_format_result_without_result() -> None:
    task = Task(task_id="t1", description="d", status="pending")
    assert format_result(task) == "task t1 has no result\n"
