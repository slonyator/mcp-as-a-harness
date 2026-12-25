"""Claims on waiting Tasks: one grant per Task, held until the Task ends."""

import asyncio
import json
from typing import Final, final, override

import pytest
from fastmcp.client.client import CallToolResult
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from logfire.testing import CaptureLogfire
from mcp.types import CallToolRequestParams
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind

from mcp_harness.contract import (
    CLAIM_WORK,
    PROOFREADING,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    Payload,
    Session,
    WorkerRole,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.spans import descends_from, error_records, exception_types, logs
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import (
    DRAFT,
    LISTED_TOOLS,
    PROOFREAD,
    REQUESTER_TOOLS,
    RESULT,
    cancel_task,
    claim,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    served,
    start_task,
    start_translation,
    text_of,
    wait_created,
)

pytestmark = [
    pytest.mark.asyncio,
]
BOUND_SECONDS: Final = 1.0
INFO: Final = "9"
CLAIMED: Final = "task claimed {task_id}"
REFUSED: Final = "task claim refused {task_id}"
_HAND_BACK_REFUSED: Final = "hand-back refused {task_id}"
_LISTED: Final = "tools listed {tools}"


@final
class Paired(Middleware):
    """Hold each claim_work call until two have entered."""

    def __init__(self) -> None:
        self._entered = 0
        self._both = asyncio.Event()

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == CLAIM_WORK:
            self._entered += 1
            if self._entered == 2:
                self._both.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await self._both.wait()
        return await call_next(context)


def attributes_of(span: ReadableSpan, *names: str) -> tuple[str, ...]:
    return tuple(str((span.attributes or {}).get(name)) for name in names)


async def test_two_racing_claimants_get_one_grant(capfire: CaptureLogfire) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(Paired())
    async with (
        served(server) as (client, _),
        Session.http(
            client.transport.url, WorkerRole(), timeout=EVENT_TIMEOUT
        ) as second,
    ):
        task = await start_task(client)
        await wait_created(capfire, task.task_id)
        outcomes = await asyncio.gather(
            claim(client, task.task_id, "worker-a"),
            claim(second, task.task_id, "worker-b"),
        )
        answers = dict(zip(("worker-a", "worker-b"), outcomes, strict=True))
        winner, loser = sorted(answers, key=answers.__getitem__)
        accepted = await hand_back(client, task.task_id, claimant=winner)
        final_state = await ended(task)

    [claimed] = logs(capfire, CLAIMED)
    [refused] = logs(capfire, REFUSED)
    calls = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == f"tools/call {CLAIM_WORK}"
        and span.kind is SpanKind.SERVER
        and attributes_of(span, "logfire.span_type") != ("pending_span",)
    ]
    assert [answers[winner], answers[loser]] == ["granted", "taken"]
    assert attributes_of(claimed, "task_id", "claimant", "logfire.level_num") == (
        task.task_id,
        winner,
        INFO,
    )
    assert attributes_of(
        refused, "task_id", "claimant", "outcome", "logfire.level_num"
    ) == (task.task_id, loser, "taken", INFO)
    assert all(
        any(descends_from(capfire, record, call) for call in calls)
        for record in (claimed, refused)
    )
    assert accepted.is_error is False
    assert outcome_of(final_state).structured_content == RESULT
    assert error_records(capfire) == []


async def test_a_claimant_keeps_its_claim_on_a_new_session(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with (
        served(server) as (client, _),
        Session.http(
            client.transport.url, WorkerRole(), timeout=EVENT_TIMEOUT
        ) as second,
    ):
        one = await start_task(client)
        other = await start_task(client)
        await wait_created(capfire, one.task_id)
        await wait_created(capfire, other.task_id)
        outcomes = [
            await claim(client, one.task_id, "worker-a"),
            await claim(client, other.task_id, "worker-b"),
            await claim(second, one.task_id, "worker-a"),
        ]
        for task in (one, other):
            await cancel_task(client, task.task_id)
            _ = await ended(task)

    assert outcomes == ["granted"] * 3
    assert [
        attributes_of(record, "task_id", "claimant")
        for record in logs(capfire, CLAIMED)
    ] == [(one.task_id, "worker-a"), (other.task_id, "worker-b")]


@pytest.mark.parametrize("failing", [False, True], ids=["complete", "fail"])
async def test_a_claimed_task_takes_a_hand_back_only_from_its_claimant(
    capfire: CaptureLogfire, *, failing: bool
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (client, _):
        task = await start_task(client)
        await wait_created(capfire, task.task_id)
        _ = await claim(client, task.task_id, "worker-a")

        async def hand_back_as(claimant: str | None) -> CallToolResult:
            if failing:
                return await hand_back_failure(
                    client, task.task_id, "refused", claimant=claimant
                )
            return await hand_back(client, task.task_id, claimant=claimant)

        refused = [await hand_back_as("worker-b"), await hand_back_as(None)]
        waiting = await task.status()
        accepted = await hand_back_as("worker-a")
        _ = await ended(task)
        late = await hand_back_as("worker-b")

    rejected = error_records(capfire)
    tool = REPORT_FAILURE if failing else SUBMIT_RESULT
    handed_back_log = (
        "task errored {task_id}" if failing else "task completed {task_id}"
    )
    assert [answer.is_error for answer in refused] == [True, True]
    assert [text_of(answer) for answer in refused] == [
        f"task {task.task_id} is claimed by another worker"
    ] * 2
    assert waiting.status == "working"
    assert accepted.is_error is False
    assert late.is_error is True
    assert text_of(late) == f"task {task.task_id} is not waiting"
    assert [span.name for span in rejected] == [f"tools/call {tool}"] * 3
    assert [exception_types(span) for span in rejected] == [[]] * 3
    [claimed] = logs(capfire, CLAIMED)
    [handed_back] = logs(capfire, handed_back_log)
    assert claimed.start_time is not None
    assert handed_back.start_time is not None
    assert claimed.start_time < handed_back.start_time
    assert [
        attributes_of(
            record, "task_id", "tool", "claimant", "outcome", "logfire.level_num"
        )
        for record in logs(capfire, _HAND_BACK_REFUSED)
    ] == [
        (task.task_id, tool, "worker-b", "taken", INFO),
        (task.task_id, tool, "null", "taken", INFO),
        (task.task_id, tool, "worker-b", "not_waiting", INFO),
    ]


async def test_a_claim_ends_with_its_task_at_the_bound(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=BOUND_SECONDS)
    async with served(server) as (client, _):
        task = await start_task(client)
        await wait_created(capfire, task.task_id)
        first = await claim(client, task.task_id, "worker-a")
        final_state = await ended(task)
        later = await claim(client, task.task_id, "worker-b")

    claimed = logs(capfire, CLAIMED)
    [refused] = logs(capfire, REFUSED)
    assert [first, later] == ["granted", "not_waiting"]
    assert len(claimed) == 1
    assert outcome_of(final_state).text == f"no result within {BOUND_SECONDS:g}s"
    assert attributes_of(refused, "task_id", "claimant", "outcome") == (
        task.task_id,
        "worker-b",
        "not_waiting",
    )


@pytest.mark.parametrize("tool", [CLAIM_WORK, SUBMIT_RESULT, REPORT_FAILURE], ids=str)
async def test_a_session_that_is_no_worker_is_refused_a_worker_tool_over_http(
    tool: str, capfire: CaptureLogfire
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with (
        served(server) as (worker, _),
        Session.http(worker.transport.url, timeout=EVENT_TIMEOUT) as requester,
    ):
        task = await start_task(requester)
        await wait_created(capfire, task.task_id)
        arguments = {
            CLAIM_WORK: Payload.claim(task.task_id, "intruder"),
            SUBMIT_RESULT: Payload.complete(task.task_id, RESULT),
            REPORT_FAILURE: Payload.fail(task.task_id, "intruded"),
        }[tool]
        listed = await requester.list_tools()
        _ = await worker.list_tools()
        refusal = await requester.call_tool(tool, arguments, raise_on_error=False)
        claimed = await claim(worker, task.task_id, "worker")
        accepted = await hand_back(worker, task.task_id, claimant="worker")
        final_state = await ended(task)

    [refused] = logs(capfire, "worker tool refused {tool}")
    [rejected] = error_records(capfire)
    assert tool not in [each.name for each in listed]
    assert {
        str((each.attributes or {}).get("tools")) for each in logs(capfire, _LISTED)
    } == {
        json.dumps(REQUESTER_TOOLS, separators=(",", ":")),
        json.dumps(LISTED_TOOLS, separators=(",", ":")),
    }
    assert refusal.is_error is True
    assert text_of(refusal) == f"{tool} is for workers only"
    assert (refused.attributes or {}).get("tool") == tool
    assert claimed == "granted"
    assert accepted.is_error is False
    assert outcome_of(final_state).structured_content == RESULT
    assert logs(capfire, "task errored {task_id}") == []
    assert (rejected.name, rejected.kind) == (f"tools/call {tool}", SpanKind.CLIENT)
    assert exception_types(rejected) == []


async def test_translation_steps_require_a_worker_id(capfire: CaptureLogfire) -> None:
    async with (
        RestartableMcpServer() as mcp,
        Session.http(mcp.url, WorkerRole(), timeout=EVENT_TIMEOUT) as worker,
    ):
        task = await start_translation(worker)
        second = f"{task.task_id}:{PROOFREADING}"
        answers: list[tuple[bool, bool, bool]] = []
        for step, result, claimant in (
            (task.task_id, DRAFT, "translator"),
            (second, PROOFREAD, "proofreader"),
        ):
            await wait_created(capfire, step)
            anonymous = await hand_back(worker, step, result)
            failure = await hand_back_failure(worker, step, "stop")
            accepted = await hand_back(worker, step, result, claimant=claimant)
            answers.append((anonymous.is_error, failure.is_error, accepted.is_error))
        final = outcome_of(await ended(task))

    assert answers == [(True, True, False)] * 2
    assert final.structured_content == PROOFREAD
    assert [
        attributes_of(log, "task_id", "tool", "outcome")
        for log in logs(capfire, _HAND_BACK_REFUSED)
    ] == [
        (step, tool, "anonymous")
        for step in (task.task_id, second)
        for tool in (SUBMIT_RESULT, REPORT_FAILURE)
    ]
    assert [(span.name, span.kind) for span in error_records(capfire)] == [
        (f"tools/call {tool}", SpanKind.CLIENT)
        for tool in (SUBMIT_RESULT, REPORT_FAILURE) * 2
    ]
