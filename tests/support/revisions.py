"""Helpers that start, refuse and claim revisions of completed Tasks."""

import asyncio
from collections.abc import Awaitable, Callable

from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp_tasks.client import ToolTask
from logfire.testing import CaptureLogfire

from mcp_harness.contract import TaskResult
from tests.conftest import EVENT_TIMEOUT
from tests.support.client import logged_task_ids
from tests.support.tasks import (
    CREATED,
    ended,
    hand_back,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    outcome_of,
    start_revision,
    start_task,
    wait_created,
)

RESULT_TWO = TaskResult(summary="Another one.", keywords=["p", "q", "r"])

REFUSAL_LOG = "revision refused {task_id}"
NO_RESULT = "has no result to revise"


async def completed_original(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> ToolTask:
    task = await start_task(client)
    await hand_back_when_waiting(client, capfire, task.task_id)
    _ = await ended(task)
    return task


async def refusal_of(task: ToolTask) -> str:
    final = await ended(task)
    assert final.status == "completed"
    assert outcome_of(final).is_error is True
    return outcome_of(final).text


async def refusal_or_none(
    task: ToolTask, client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> str | None:
    for _ in range(int(EVENT_TIMEOUT / 0.01)):
        status = await task.status()
        if status.status == "completed":
            return await refusal_of(task)
        if task.task_id in logged_task_ids(capfire, CREATED):
            _ = await hand_back(client, task.task_id, RESULT_TWO)
            _ = await ended(task)
            return None
        await asyncio.sleep(0.01)
    raise AssertionError


type Arrange = Callable[
    [Client[FastMCPTransport], CaptureLogfire], Awaitable[tuple[str, list[str]]]
]


async def unknown_target(
    _client: Client[FastMCPTransport], _capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    return "no-such-task", []


async def waiting_target(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    waiting = await start_task(client)
    await wait_created(capfire, waiting.task_id)
    return waiting.task_id, [waiting.task_id]


async def failed_target(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    failed = await start_task(client)
    await hand_back_failure_when_waiting(client, capfire, failed.task_id, "no")
    _ = await ended(failed)
    return failed.task_id, [failed.task_id]


async def cancelled_target(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    cancelled = await start_task(client)
    await wait_created(capfire, cancelled.task_id)
    await cancelled.cancel()
    return cancelled.task_id, [cancelled.task_id]


async def revised(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[ToolTask, ToolTask]:
    original = await completed_original(client, capfire)
    revision = await start_revision(client, original.task_id)
    await wait_created(capfire, revision.task_id)
    _ = await hand_back(client, revision.task_id, RESULT_TWO)
    _ = await ended(revision)
    return original, revision


async def revision_target(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    original, revision = await revised(client, capfire)
    return revision.task_id, [original.task_id, revision.task_id]


async def claimed_target(
    client: Client[FastMCPTransport], capfire: CaptureLogfire
) -> tuple[str, list[str]]:
    original, revision = await revised(client, capfire)
    return original.task_id, [original.task_id, revision.task_id]
