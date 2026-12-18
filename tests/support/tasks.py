"""Helpers that run process_task as an MCP Task and read how it ended."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager
from typing import ClassVar, Final, final, override

from fastmcp import Client, FastMCP
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import ClientTransport
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp_events import EventOccurrence, EventSubscription
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    REVISE_TASK,
    TASK_CREATED,
    Payload,
    TaskCreated,
    TaskResult,
)
from mcp_harness.contract.upstream.tasks import ToolCall
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
    tolerate_unclosed_push_stream,
    wait_until_active,
)
from tests.support.client import LOG_POLL_SECONDS, logged_task_ids
from tests.support.streams import OPEN_SUBSCRIPTION

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])
TEXT = "Some text."


class Block(BaseModel):
    text: str


class Outcome(BaseModel):
    """The tool result a finished Task carries."""

    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    content: list[Block]
    is_error: bool = Field(default=False, alias="isError")
    structured_content: TaskResult | None = Field(
        default=None, alias="structuredContent"
    )

    @property
    def text(self) -> str:
        """The text of the sole content block."""
        [block] = self.content
        return block.text


class _Finished(BaseModel):
    result: Outcome


class _Content(BaseModel):
    content: list[Block]


_TOOL_RESULT: Final = TypeAdapter(CallToolResult)


async def start_task[TransportT: ClientTransport](
    client: Client[TransportT], description: str = TEXT
) -> ToolTask:
    """Start process_task as an MCP Task and return its handle."""
    return await ToolCall.start(client, PROCESS_TASK, Payload.process(description))


async def start_revision[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str, feedback: str = "Make it shorter."
) -> ToolTask:
    """Start revise_task as an MCP Task and return its handle."""
    return await ToolCall.start(client, REVISE_TASK, Payload.revise(task_id, feedback))


SENTINEL: Final = "Sentinel."


async def collect_through_sentinel(
    subscription: EventSubscription,
) -> list[EventOccurrence]:
    """Receive created occurrences up to and including the sentinel's."""
    received: list[EventOccurrence] = []
    with tolerate_unclosed_push_stream():
        async with aclosing(aiter(subscription)) as occurrences:
            while True:
                received.append(await anext(occurrences))
                if TaskCreated.parse(received[-1]).description == SENTINEL:
                    return received


async def listen_through_sentinel[TransportT: ClientTransport](
    client: Client[TransportT],
) -> asyncio.Task[list[EventOccurrence]]:
    """Subscribe to task.created and collect until a sentinel Task is announced."""
    opened = OPEN_SUBSCRIPTION(client, TASK_CREATED)
    received = asyncio.create_task(collect_through_sentinel(opened))
    await wait_until_active(opened)
    return received


async def drain_with_sentinel[TransportT: ClientTransport](
    client: Client[TransportT],
    capfire: CaptureLogfire,
    received: asyncio.Task[list[EventOccurrence]],
) -> list[str]:
    """Start a sentinel Task and return the created ids announced before it."""
    sentinel = await start_task(client, SENTINEL)
    await hand_back_when_waiting(client, capfire, sentinel.task_id)
    async with asyncio.timeout(EVENT_TIMEOUT):
        occurrences = await received
    assert occurrences[-1].event_id == sentinel.task_id
    return [occurrence.event_id for occurrence in occurrences[:-1]]


async def hand_back[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str, result: TaskResult = RESULT
) -> CallToolResult:
    """Call complete_task, returning a tool error result instead of raising."""
    return await client.call_tool(
        COMPLETE_TASK, Payload.complete(task_id, result), raise_on_error=False
    )


async def hand_back_when_waiting[TransportT: ClientTransport](
    client: Client[TransportT],
    capfire: CaptureLogfire,
    task_id: str,
    result: TaskResult = RESULT,
) -> None:
    """Hand a result back once the Task is created; it must be accepted."""
    await wait_created(capfire, task_id)
    accepted = await hand_back(client, task_id, result)
    assert not accepted.is_error


async def hand_back_failure_when_waiting[TransportT: ClientTransport](
    client: Client[TransportT], capfire: CaptureLogfire, task_id: str, message: str
) -> None:
    """Hand a failure back once the Task is created; it must be accepted."""
    await wait_created(capfire, task_id)
    accepted = await hand_back_failure(client, task_id, message)
    assert not accepted.is_error


async def wait_created(capfire: CaptureLogfire, task_id: str) -> None:
    """Wait until the server has logged `task created {task_id}`."""
    for _ in range(int(EVENT_TIMEOUT / LOG_POLL_SECONDS)):
        if task_id in logged_task_ids(capfire, CREATED):
            return
        await asyncio.sleep(LOG_POLL_SECONDS)
    msg = f"the server never logged {CREATED!r} for {task_id}"
    raise AssertionError(msg)


async def hand_back_failure[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str, message: str
) -> CallToolResult:
    """Call fail_task, returning a tool error result instead of raising."""
    return await client.call_tool(
        FAIL_TASK, Payload.fail(task_id, message), raise_on_error=False
    )


async def ended(task: ToolTask) -> ClientGetTaskResult:
    """Wait until the Task reaches a terminal status."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await task.wait()


def outcome_of(final: ClientGetTaskResult) -> Outcome:
    """Read the tool result a completed Task carries."""
    raw = final.model_dump_json(include={"result"})
    return _Finished.model_validate_json(raw).result


def text_of(result: CallToolResult) -> str:
    """The text of the sole content block of a tool result."""
    raw = _TOOL_RESULT.dump_json(result, include={"content"})
    [block] = _Content.model_validate_json(raw).content
    return block.text


def known_by_id[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> ToolTask:
    """A handle on a process_task Task by its id alone, as another client has it."""
    fields = {
        "taskId": task_id,
        "status": "working",
        "createdAt": "",
        "lastUpdatedAt": "",
        "resultType": "task",
    }
    created = ClientCreateTaskResult.model_validate_json(json.dumps(fields))
    return ToolTask(client, PROCESS_TASK, created)


async def cancel_task[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> None:
    """Cancel a process_task Task by its id alone, as another client would."""
    await known_by_id(client, task_id).cancel()


CREATED: Final = "task created {task_id}"


@asynccontextmanager
async def ending_tasks(
    server: FastMCP[None], capfire: CaptureLogfire
) -> AsyncGenerator[None]:
    """Keep an observer connected; on exit cancel every Task the server created.

    A server whose last client leaves waits for the bodies of its running Tasks,
    so a test that never hands a Task back would sit through the result timeout.
    The observer outlives the code under test, so ending the Tasks proves nothing
    less than leaving them running did.
    """
    async with connect(server) as observer:
        yield
        for task_id in logged_task_ids(capfire, CREATED):
            await cancel_task(observer, task_id)


@final
class RejectTaskReads(Middleware):
    """Answer every `method` with an invalid-params error of its own once armed."""

    def __init__(self, method: str = "tasks/get") -> None:
        self.method = method
        self.armed = False

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if self.armed and context.method == self.method:
            raise MCPError(INVALID_PARAMS, "bad params for test")
        return await call_next(context)
