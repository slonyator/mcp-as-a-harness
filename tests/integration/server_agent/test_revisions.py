"""A revision is processed by the event agent as a Task linked to its original."""

from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

from mcp_harness import telemetry
from mcp_harness.contract import SKILL_FILE, Session
from mcp_harness.mcp_server.server import SKILLS_DIR
from mcp_harness.server_agent import __main__ as entry
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
from tests.support.client import wait_for_logs
from tests.support.http_server import RestartableMcpServer
from tests.support.revisions import RESULT_TWO
from tests.support.server_agent import (
    HOST_POLICY,
    REVISION_POLICY,
    SERVER,
    TASK_SKILL,
    RecordingModel,
    event_agent,
    guided,
    wait_for_lost_stream,
)
from tests.support.tasks import (
    TEXT,
    ended,
    outcome_of,
    start_revision,
    start_task,
)

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectReceiveStream:ResourceWarning"
    ),
]

SHIPPED_BODY = (
    (SKILLS_DIR / TASK_SKILL / SKILL_FILE)
    .read_text(encoding="utf-8")
    .split("\n---\n", 1)[1]
    .strip()
)
FEEDBACK = "Name the release."
REVISION_PROMPT = (
    '{"description":"Some text.","original_result":'
    '{"summary":"A short summary.","keywords":["alpha","beta","gamma"]},'
    '"feedback":"Name the release."}'
)
RECORDS = {
    "announced": "task created {task_id}",
    "received": "event received {event_type} {task_id}",
    "selected": "skill selection {task_id}",
    "loaded": "skill loaded {skill_uri} for {task_id}",
    "ran": "agent run {task_id}",
    "completed": "task completed {task_id}",
}
REVISION_RECORDS = tuple(RECORDS.values())
LINKED_RECORDS = [RECORDS["announced"], RECORDS["received"], RECORDS["ran"]]
REFUSED = "revision refused {task_id}"


@asynccontextmanager
async def serving(
    capfire: CaptureLogfire, model: RecordingModel
) -> AsyncGenerator[RestartableMcpServer]:
    async with AsyncExitStack() as stack:
        _ = stack.enter_context(telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES))
        _ = stack.enter_context(tolerate_unclosed_push_stream())
        mcp = await stack.enter_async_context(RestartableMcpServer())
        async with event_agent(mcp, model.worker()):
            await wait_for_logs(capfire, "subscribed to {event_type}", 1)
            yield mcp
            await mcp.stop()
            await wait_for_lost_stream(capfire)


def records_of(capfire: CaptureLogfire, task_id: str) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.msg_template") in REVISION_RECORDS
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and (span.attributes or {}).get("task_id") == task_id
    ]


def linked_to(capfire: CaptureLogfire, task_id: str, name: str) -> str | None:
    [span] = [span for span in records_of(capfire, task_id) if template(span) == name]
    linked = (span.attributes or {}).get("revision_of")
    return None if linked is None else str(linked)


def template(span: ReadableSpan) -> str:
    return str((span.attributes or {}).get("logfire.msg_template"))


async def test_a_revision_is_processed_as_a_linked_task(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    async with (
        serving(capfire, model) as mcp,
        Session.http(mcp.url, timeout=EVENT_TIMEOUT) as client,
    ):
        original = await start_task(client, "Some text.")
        original_outcome = outcome_of(await ended(original))
        model.result = RESULT_TWO
        revision = await start_revision(client, original.task_id, FEEDBACK)
        revision_outcome = outcome_of(await ended(revision))
        reread = outcome_of(await ended(original))

    records = records_of(capfire, revision.task_id)
    linked = [
        template(span)
        for span in records
        if (span.attributes or {}).get("revision_of") == original.task_id
    ]
    assert revision_outcome.structured_content == RESULT_TWO
    assert reread.structured_content == original_outcome.structured_content
    assert model.prompts == ["Some text.", REVISION_PROMPT]
    [first, second] = [text or "" for text in model.instructions]
    assert first.startswith(f"{HOST_POLICY}\n\nServer: {SERVER}")
    assert second.startswith(f"{REVISION_POLICY}\n\nServer: {SERVER}")
    assert first.removeprefix(HOST_POLICY) == second.removeprefix(REVISION_POLICY)
    assert [template(span) for span in records] == list(REVISION_RECORDS)
    assert linked == LINKED_RECORDS
    assert logs(capfire, REFUSED) == []
    assert error_records(capfire) == []


async def test_a_refused_revision_reaches_no_worker_and_records_no_error(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    async with (
        serving(capfire, model) as mcp,
        Session.http(mcp.url, timeout=EVENT_TIMEOUT) as client,
    ):
        original = await start_task(client, TEXT)
        _ = await ended(original)
        revision = await start_revision(client, original.task_id, FEEDBACK)
        _ = await ended(revision)
        again = await start_revision(client, original.task_id, "Again.")
        of_revision = await start_revision(client, revision.task_id, "Again.")
        again_outcome = outcome_of(await ended(again))
        of_revision_outcome = outcome_of(await ended(of_revision))
        sentinel = await start_task(client, "Sentinel.")
        _ = await ended(sentinel)

    received = [
        str((span.attributes or {}).get("task_id"))
        for span in logs(capfire, "event received {event_type} {task_id}")
    ]
    warnings = {
        str((span.attributes or {}).get("revision_id")): span.attributes
        for span in logs(capfire, REFUSED)
    }
    assert again_outcome.text == f"task {original.task_id} was already revised"
    assert of_revision_outcome.text == f"task {revision.task_id} is a revision"
    assert received == [original.task_id, revision.task_id, sentinel.task_id]
    assert set(warnings) == {again.task_id, of_revision.task_id}
    again_warning = warnings[again.task_id]
    assert again_warning is not None
    assert again_warning["task_id"] == original.task_id
    assert again_warning["reason"] == again_outcome.text
    of_revision_warning = warnings[of_revision.task_id]
    assert of_revision_warning is not None
    assert of_revision_warning["task_id"] == revision.task_id
    assert of_revision_warning["reason"] == of_revision_outcome.text
    assert error_records(capfire) == []


async def test_the_event_not_the_text_selects_the_revision_policy(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    async with (
        serving(capfire, model) as mcp,
        Session.http(mcp.url, timeout=EVENT_TIMEOUT) as client,
    ):
        original = await start_task(client, TEXT)
        _ = await ended(original)
        revision = await start_revision(client, original.task_id, FEEDBACK)
        revised_outcome = outcome_of(await ended(revision))
        lookalike = await start_task(client, REVISION_PROMPT)
        plain_outcome = outcome_of(await ended(lookalike))

    assert model.prompts == [TEXT, REVISION_PROMPT, REVISION_PROMPT]
    assert model.selection_prompts == [TEXT, TEXT, REVISION_PROMPT]
    assert model.instructions == [
        guided(SHIPPED_BODY),
        guided(SHIPPED_BODY, policy=REVISION_POLICY),
        guided(SHIPPED_BODY),
    ]
    assert revised_outcome.structured_content == model.result
    assert plain_outcome.structured_content == model.result
    assert linked_to(capfire, revision.task_id, RECORDS["ran"]) == original.task_id
    assert linked_to(capfire, revision.task_id, RECORDS["received"]) == original.task_id
    assert linked_to(capfire, lookalike.task_id, RECORDS["ran"]) is None
    assert linked_to(capfire, lookalike.task_id, RECORDS["received"]) is None
    assert error_records(capfire) == []
