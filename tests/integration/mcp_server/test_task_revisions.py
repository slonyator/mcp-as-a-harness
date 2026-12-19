"""A revision is a separate Task, linked, announced and ended like any other."""

import asyncio

import docket
import pytest
from fastmcp_tasks.input_store import mark_cancelled
from fastmcp_tasks.keys import build_task_key, parse_task_key
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    PROCESS_TASK,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    Revision,
    TaskCreated,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.server import TASK_SLOTS
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, finished, logs
from tests.support.client import logged_task_ids, wait_for_logs
from tests.support.revisions import (
    NO_RESULT,
    REFUSAL_LOG,
    RESULT_TWO,
    Arrange,
    cancelled_target,
    claimed_target,
    completed_original,
    failed_target,
    refusal_of,
    refusal_or_none,
    revised,
    revision_target,
    unknown_target,
    waiting_target,
)
from tests.support.tasks import (
    CREATED,
    RESULT,
    TEXT,
    conflicting_docket_environment,
    drain_with_sentinel,
    ended,
    error_logs,
    expected_ending,
    hand_back,
    hand_back_failure,
    hand_back_when_waiting,
    only_ending,
    outcome_of,
    recording_server,
    served,
    start_revision,
    start_task,
    unexpected_shutdown_errors,
    wait_created,
)

pytestmark = pytest.mark.asyncio
WARN = 13
COMPLETED = "task completed {task_id}"
ENDED = "task ended {task_id}"
TASK_RECORDS = (
    CREATED,
    COMPLETED,
    "task errored {task_id}",
    "task timed out {task_id}",
    ENDED,
)
SLOT_SETTLE_SECONDS = 0.25


def records_of(capfire: CaptureLogfire, task_id: str) -> list[str]:
    return [
        str(span.attributes["logfire.msg_template"])
        for span in finished(capfire, "task ")
        if span.attributes is not None
        and span.attributes.get("task_id") == task_id
        and span.attributes.get("logfire.msg_template") in TASK_RECORDS
    ]


async def test_a_revision_is_a_new_task_announced_with_its_link(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
) -> None:
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await completed_original(client, capfire)
        revision = await start_revision(client, original.task_id, "Shorter.")
        occurrences = await heard.wait_for(2)
        _ = await hand_back(client, revision.task_id, RESULT_TWO)
        final = await ended(revision)
        reread = await ended(original)
        scenario_errors = error_logs(caplog)
        shutdown_from = len(caplog.records)

    announced = TaskCreated.parse(occurrences[1])
    assert occurrences[1].event_id == revision.task_id
    assert announced == TaskCreated(
        task_id=revision.task_id,
        description=TEXT,
        revision=Revision(
            original_task_id=original.task_id,
            original_result=RESULT,
            feedback="Shorter.",
        ),
    )
    assert outcome_of(final).structured_content == RESULT_TWO
    assert outcome_of(reread).structured_content == RESULT
    [log] = [
        span
        for span in logs(capfire, CREATED)
        if span.attributes is not None
        and span.attributes["task_id"] == revision.task_id
    ]
    assert log.attributes is not None
    assert log.attributes["revision_of"] == original.task_id
    assert error_records(capfire) == []
    assert scenario_errors == []
    assert unexpected_shutdown_errors(caplog.records[shutdown_from:]) == []


@pytest.mark.parametrize(
    ("arrange", "reason"),
    [
        (unknown_target, NO_RESULT),
        (waiting_target, NO_RESULT),
        (failed_target, NO_RESULT),
        (cancelled_target, NO_RESULT),
        (revision_target, "is a revision"),
        (claimed_target, "was already revised"),
    ],
    ids=["unknown", "waiting", "failed", "cancelled", "revision", "claimed"],
)
async def test_a_revision_is_refused_when_the_original_cannot_be_revised(
    capfire: CaptureLogfire, arrange: Arrange, reason: str
) -> None:
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        target, before = await arrange(client, capfire)
        refused = await start_revision(client, target)
        message = await refusal_of(refused)
        announced = await drain_with_sentinel(client, capfire, heard)

    [warning] = logs(capfire, REFUSAL_LOG)
    assert announced == before
    assert message == f"task {target} {reason}"
    assert warning.attributes is not None
    assert warning.attributes["task_id"] == target
    assert warning.attributes["revision_id"] == refused.task_id
    assert warning.attributes["reason"] == message
    assert warning.attributes["logfire.level_num"] == WARN
    assert error_records(capfire) == []


async def test_a_revision_of_a_timed_out_original_is_refused(
    capfire: CaptureLogfire,
) -> None:
    async with served(Instance.create(result_timeout_seconds=1.0)) as (client, heard):
        original = await start_task(client)
        final = await ended(original)
        refused = await start_revision(client, original.task_id)
        message = await refusal_of(refused)
        announced = await drain_with_sentinel(client, capfire, heard)

    assert outcome_of(final).is_error is True
    assert message == f"task {original.task_id} {NO_RESULT}"
    assert announced == [original.task_id]
    [warning] = logs(capfire, REFUSAL_LOG)
    assert warning.attributes is not None
    assert warning.attributes["revision_id"] == refused.task_id
    assert error_records(capfire) == []


async def test_a_waiting_original_is_revised_once_it_completes(
    capfire: CaptureLogfire,
) -> None:
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await start_task(client)
        await wait_created(capfire, original.task_id)
        early = await start_revision(client, original.task_id)
        message = await refusal_of(early)
        _ = await hand_back(client, original.task_id)
        _ = await ended(original)
        later = await start_revision(client, original.task_id)
        await wait_created(capfire, later.task_id)
        _ = await hand_back(client, later.task_id, RESULT_TWO)
        _ = await ended(later)
        announced = await drain_with_sentinel(client, capfire, heard)

    assert message == f"task {original.task_id} {NO_RESULT}"
    assert announced == [original.task_id, later.task_id]
    [warning] = logs(capfire, REFUSAL_LOG)
    assert warning.attributes is not None
    assert warning.attributes["revision_id"] == early.task_id


async def test_a_cancellation_after_the_hand_back_refuses_a_revision(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    states: list[docket.ExecutionState] = []
    accepted: list[bool] = []
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)

    async def hand_back_then_wait(
        store: docket.Docket, task_scope: str | None, task_id: str, ttl_seconds: int
    ) -> None:
        await mark_cancelled(store, task_scope, task_id, ttl_seconds)
        tool = await server.get_tool(PROCESS_TASK)
        assert tool is not None
        key = build_task_key(task_scope, task_id, "tool", tool.key)
        result = await hand_back(client, task_id)
        accepted.append(not result.is_error)
        async with asyncio.timeout(EVENT_TIMEOUT):
            while True:
                execution = await store.get_execution(key)
                assert execution is not None
                await execution.sync()
                if execution.state in {
                    docket.ExecutionState.COMPLETED,
                    docket.ExecutionState.FAILED,
                }:
                    states.append(execution.state)
                    return
                await asyncio.sleep(0.01)

    monkeypatch.setattr("fastmcp_tasks.handlers.mark_cancelled", hand_back_then_wait)
    async with served(server) as (client, heard):
        original = await start_task(client)
        await wait_created(capfire, original.task_id)
        await original.cancel()
        status = await original.status()
        refused = await start_revision(client, original.task_id)
        message = await refusal_of(refused)
        announced = await drain_with_sentinel(client, capfire, heard)

    assert accepted == [True]
    assert states == [docket.ExecutionState.COMPLETED]
    assert status.status == "cancelled"
    assert message == f"task {original.task_id} {NO_RESULT}"
    assert announced == [original.task_id]
    assert len(logs(capfire, REFUSAL_LOG)) == 1


async def test_a_revision_right_after_a_completed_read_is_admitted(
    capfire: CaptureLogfire,
) -> None:
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await start_task(client)
        await hand_back_when_waiting(client, capfire, original.task_id)
        final = await ended(original)
        revision = await start_revision(client, original.task_id)
        await wait_created(capfire, revision.task_id)
        _ = await hand_back(client, revision.task_id, RESULT_TWO)
        _ = await ended(revision)
        created = logged_task_ids(capfire, CREATED)
        completed = logged_task_ids(capfire, COMPLETED)
        announced = await drain_with_sentinel(client, capfire, heard)

    assert final.status == "completed"
    assert announced == [original.task_id, revision.task_id]
    assert created == [original.task_id, revision.task_id]
    assert completed == [original.task_id, revision.task_id]
    assert logs(capfire, REFUSAL_LOG) == []


async def test_a_revision_of_an_expired_original_is_refused(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    expired: list[str] = []
    lookup = docket.Docket.get_execution

    async def lost(store: docket.Docket, key: str) -> docket.Execution | None:
        if parse_task_key(key)["client_task_id"] in expired:
            return None
        return await lookup(store, key)

    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await completed_original(client, capfire)
        monkeypatch.setattr(docket.Docket, "get_execution", lost)
        expired.append(original.task_id)
        refused = await start_revision(client, original.task_id)
        message = await refusal_of(refused)
        announced = await drain_with_sentinel(client, capfire, heard)

    assert message == f"task {original.task_id} {NO_RESULT}"
    assert announced == [original.task_id]
    [warning] = logs(capfire, REFUSAL_LOG)
    assert warning.attributes is not None
    assert warning.attributes["task_id"] == original.task_id
    assert warning.attributes["revision_id"] == refused.task_id
    assert error_records(capfire) == []


async def test_concurrent_revisions_of_one_task_admit_exactly_one(
    capfire: CaptureLogfire,
) -> None:
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await completed_original(client, capfire)
        first, second = await asyncio.gather(
            start_revision(client, original.task_id),
            start_revision(client, original.task_id),
        )
        tasks = [first, second]
        outcomes = [await refusal_or_none(task, client, capfire) for task in tasks]
        created = logged_task_ids(capfire, CREATED)
        completed = logged_task_ids(capfire, COMPLETED)
        announced = await drain_with_sentinel(client, capfire, heard)

    [admitted] = [t.task_id for t, o in zip(tasks, outcomes, strict=True) if o is None]
    [refused] = [
        t.task_id for t, o in zip(tasks, outcomes, strict=True) if o is not None
    ]
    [warning] = logs(capfire, REFUSAL_LOG)
    assert [o for o in outcomes if o is not None] == [
        f"task {original.task_id} was already revised"
    ]
    assert announced == [original.task_id, admitted]
    assert created == [original.task_id, admitted]
    assert completed == [original.task_id, admitted]
    assert warning.attributes is not None
    assert warning.attributes["task_id"] == original.task_id
    assert warning.attributes["revision_id"] == refused
    assert error_records(capfire) == []


@pytest.mark.parametrize(
    ("ending", "handed_back", "status", "failure", "records"),
    [
        (
            "failed",
            [False],
            "completed",
            (True, "no"),
            [CREATED, "task errored {task_id}", ENDED],
        ),
        (
            "timed-out",
            [],
            "completed",
            (True, "no result within 1s"),
            [CREATED, "task timed out {task_id}", ENDED],
        ),
        ("cancelled", [], "cancelled", None, [CREATED, ENDED]),
    ],
)
async def test_an_ended_attempt_keeps_the_original_claimed(
    capfire: CaptureLogfire,
    *,
    ending: str,
    handed_back: list[bool],
    status: str,
    failure: tuple[bool, str] | None,
    records: list[str],
) -> None:
    timeout = 1.0 if ending == "timed-out" else EVENT_TIMEOUT
    accepted: list[bool] = []
    async with served(Instance.create(result_timeout_seconds=timeout)) as (
        client,
        heard,
    ):
        original = await start_task(client)
        await hand_back_when_waiting(client, capfire, original.task_id)
        _ = await ended(original)
        attempt = await start_revision(client, original.task_id)
        await wait_created(capfire, attempt.task_id)
        if ending == "failed":
            result = await hand_back_failure(client, attempt.task_id, "no")
            accepted.append(result.is_error)
        if ending == "cancelled":
            await attempt.cancel()
            last = await attempt.status()
        else:
            last = await ended(attempt)
        again = await start_revision(client, original.task_id)
        message = await refusal_of(again)
        announced = await drain_with_sentinel(client, capfire, heard)
        await wait_for_logs(capfire, ENDED, 4)

    assert accepted == handed_back
    assert records_of(capfire, attempt.task_id) == records
    assert error_records(capfire) == []
    assert last.status == status
    outcome = outcome_of(last) if last.status == "completed" else None
    assert (None if outcome is None else (outcome.is_error, outcome.text)) == failure
    assert message == f"task {original.task_id} was already revised"
    assert announced == [original.task_id, attempt.task_id]


async def test_a_revision_cancelled_while_queued_claims_nothing(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    conflicting_docket_environment(monkeypatch)
    async with served(Instance.create(result_timeout_seconds=EVENT_TIMEOUT)) as (
        client,
        heard,
    ):
        original = await completed_original(client, capfire)
        fillers = [await start_task(client) for _ in range(TASK_SLOTS)]
        for filler in fillers:
            await wait_created(capfire, filler.task_id)
        queued = await start_revision(client, original.task_id)
        await asyncio.sleep(SLOT_SETTLE_SECONDS)
        await queued.cancel()
        for filler in fillers:
            _ = await hand_back(client, filler.task_id)
            _ = await ended(filler)
        retry = await start_revision(client, original.task_id)
        await wait_created(capfire, retry.task_id)
        _ = await hand_back(client, retry.task_id, RESULT_TWO)
        _ = await ended(retry)
        announced = await drain_with_sentinel(client, capfire, heard)
        await wait_for_logs(capfire, ENDED, TASK_SLOTS + 4)

    assert records_of(capfire, queued.task_id) == [ENDED]
    assert records_of(capfire, retry.task_id) == [CREATED, COMPLETED, ENDED]
    assert error_records(capfire) == []
    assert queued.task_id not in announced
    assert announced == [
        original.task_id,
        *[filler.task_id for filler in fillers],
        retry.task_id,
    ]


async def test_a_completed_revision_is_announced_as_completed_once(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder, server = recording_server(monkeypatch)
    async with served(server) as (client, _):
        original, revision = await revised(client, capfire)
        await recorder.wait_for([original.task_id, revision.task_id])

    assert only_ending(recorder, revision.task_id) == expected_ending(
        revision.task_id, TASK_COMPLETED, "completed", is_error=False
    )
    assert logged_task_ids(capfire, CREATED) == [
        original.task_id,
        revision.task_id,
    ]
    assert error_records(capfire) == []


async def test_a_refused_revision_is_announced_as_failed_without_a_created_event(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder, server = recording_server(monkeypatch)
    async with served(server) as (client, _):
        refused = await start_revision(client, "no-such-task")
        message = await refusal_of(refused)
        await recorder.wait_for([refused.task_id])

    assert message == f"task no-such-task {NO_RESULT}"
    assert only_ending(recorder, refused.task_id) == expected_ending(
        refused.task_id, TASK_FAILED, "completed", is_error=True
    )
    assert logged_task_ids(capfire, CREATED) == []


async def test_a_revision_cancelled_while_queued_is_announced_as_cancelled(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    conflicting_docket_environment(monkeypatch)
    recorder, server = recording_server(monkeypatch)
    async with served(server) as (client, _):
        original = await completed_original(client, capfire)
        fillers = [await start_task(client) for _ in range(TASK_SLOTS)]
        for filler in fillers:
            await wait_created(capfire, filler.task_id)
        queued = await start_revision(client, original.task_id)
        await asyncio.sleep(SLOT_SETTLE_SECONDS)
        await queued.cancel()
        await recorder.wait_for([queued.task_id])
        for filler in fillers:
            _ = await hand_back(client, filler.task_id)
        await recorder.wait_for([filler.task_id for filler in fillers])

    assert only_ending(recorder, queued.task_id) == expected_ending(
        queued.task_id, TASK_CANCELLED, "cancelled", is_error=None
    )
    assert queued.task_id not in logged_task_ids(capfire, CREATED)


async def test_a_revision_of_an_original_announced_cancelled_is_refused(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder, server = recording_server(monkeypatch)
    async with served(server) as (client, _):
        original = await start_task(client)
        await wait_created(capfire, original.task_id)
        await original.cancel()
        await recorder.wait_for([original.task_id])
        refused = await start_revision(client, original.task_id)
        message = await refusal_of(refused)
        await recorder.wait_for([refused.task_id])

    assert only_ending(recorder, original.task_id) == expected_ending(
        original.task_id, TASK_CANCELLED, "cancelled", is_error=None
    )
    assert message == f"task {original.task_id} {NO_RESULT}"
    assert only_ending(recorder, refused.task_id) == expected_ending(
        refused.task_id, TASK_FAILED, "completed", is_error=True
    )
    assert logged_task_ids(capfire, CREATED) == [original.task_id]
