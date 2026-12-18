import asyncio
import logging
import threading
from collections import defaultdict
from datetime import datetime
from functools import partial
from typing import final, override

import docket
import logfire as server_logfire
import pytest
from docket import Docket, Execution
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import (
    EventsClientExtension,
    EventsExtension,
    models,
)
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.models import GetTaskResult
from fastmcp_tasks.input_store import mark_cancelled
from fastmcp_tasks.keys import build_task_key, parse_task_key
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    PROTOCOL_ERROR,
    REVISE_TASK,
    SKILL_FILE,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_CREATED,
    TASK_FAILED,
    Payload,
    Revision,
    TaskCreated,
    TaskResult,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.server import (
    SKILLS_DIR,
    TASK_SLOTS,
    Waiters,
)
from tests.conftest import EVENT_TIMEOUT, connect, listen
from tests.spans import (
    descends_from,
    error_records,
    exception_types,
    finished,
    logs,
    server_span,
    span_context,
)
from tests.support.held_commit import HeldCommit
from tests.support.revisions import (
    NO_RESULT,
    REFUSAL_LOG,
    Arrange,
    cancelled_target,
    claimed_target,
    completed_original,
    failed_target,
    refusal_of,
    refusal_or_none,
    revision_target,
    unknown_target,
    waiting_target,
)
from tests.support.server_agent import CONVERSATION_SKILL, TASK_SKILL, skill_uri
from tests.support.tasks import (
    RESULT,
    TEXT,
    EndingRecorder,
    RecordedEnding,
    drain_with_sentinel,
    ended,
    hand_back,
    hand_back_failure,
    hand_back_when_waiting,
    listen_through_sentinel,
    outcome_of,
    recording_server,
    settled,
    start_revision,
    start_task,
    wait_created,
)

RESULT_ONE = TaskResult(summary="One sentence.", keywords=["x", "y", "z"])
RESULT_TWO = TaskResult(summary="Another one.", keywords=["p", "q", "r"])
CREATED_LOG = "task created {task_id}"
WARN = 13
INFO = 9
SLOT_SETTLE_SECONDS = 0.25
EVENT_NAMES = {TASK_CREATED, TASK_COMPLETED, TASK_FAILED, TASK_CANCELLED}
OUTCOME_LOGS = (
    "task completed {task_id}",
    "task errored {task_id}",
    "task timed out {task_id}",
)


class InjectedLookupError(Exception):
    pass


@final
class LookupFaults:
    """A Docket whose execution lookups can be made to fail once, per Task."""

    def __init__(self) -> None:
        self.armed = False
        self.failed = asyncio.Event()
        self.subscribed: defaultdict[str, asyncio.Event] = defaultdict(asyncio.Event)

    def docket(self, monkeypatch: pytest.MonkeyPatch) -> type[Docket]:
        faults = self

        @final
        class FaultyDocket(Docket):
            @override
            async def get_execution(self, key: str) -> Execution | None:
                if faults.armed:
                    faults.armed = False
                    faults.failed.set()
                    raise InjectedLookupError
                execution = await super().get_execution(key)
                if execution is not None:
                    subscribed = faults.subscribed[key.split(":")[1]]
                    original = execution.subscribe

                    monkeypatch.setattr(
                        execution, "subscribe", partial(original, ready=subscribed)
                    )
                return execution

        return FaultyDocket


@final
class HeldLookups:
    """A Docket whose execution lookups wait until they are released."""

    def __init__(self) -> None:
        self.released = asyncio.Event()

    def docket(self) -> type[Docket]:
        held = self

        @final
        class SlowDocket(Docket):
            @override
            async def get_execution(self, key: str) -> Execution | None:
                _ = await held.released.wait()
                return await super().get_execution(key)

        return SlowDocket


@final
class FailingStatusReads:
    """The status read of an ending, failing with one given MCP error."""

    def __init__(self, code: int, message: str) -> None:
        self.error = MCPError(code, message)
        self.attempted = asyncio.Event()

    async def read(self, _server: FastMCP[None], _task_id: str) -> GetTaskResult:
        self.attempted.set()
        raise self.error


class OutputSchema(BaseModel):
    type: str
    required: set[str]
    properties: dict[str, JsonValue]


class RevisionInput(BaseModel):
    required: list[str]
    properties: dict[str, JsonValue]


class RevisionListing(BaseModel):
    description: str
    input_schema: RevisionInput
    output_schema: OutputSchema


class Listing(BaseModel):
    description: str
    input_schema: dict[str, JsonValue]
    output_schema: OutputSchema


def skills_client() -> Client[FastMCPTransport]:
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    return Client(FastMCPTransport(Instance.create()), extensions=extensions)


def log_spans(capfire: CaptureLogfire, name: str) -> list[ReadableSpan]:
    return [span for span in capfire.exporter.exported_spans if span.name == name]


async def wait_for_worker_span(capfire: CaptureLogfire) -> None:
    for _ in range(500):
        if any(
            span.name.startswith("tool:process_task@")
            and span.attributes is not None
            and span.attributes.get("logfire.span_type") != "pending_span"
            for span in capfire.exporter.exported_spans
        ):
            return
        await asyncio.sleep(0.01)
    msg = "the worker span never finished"
    raise AssertionError(msg)


def conflicting_docket_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FASTMCP_DOCKET_URL", "redis://127.0.0.1:1/0")
    monkeypatch.setenv("FASTMCP_DOCKET_NAME", "shared")
    monkeypatch.setenv("FASTMCP_DOCKET_CONCURRENCY", "1")
    monkeypatch.setenv("FASTMCP_DOCKET_EXECUTION_TTL", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_REDELIVERY_TIMEOUT", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_PARENT_TASK_SPANS", "false")


def only_ending(recorder: EndingRecorder, task_id: str) -> RecordedEnding:
    [announced] = recorder.records[task_id]
    return announced


def expected_ending(
    task_id: str, event_type: str, status: str, *, is_error: bool | None
) -> RecordedEnding:
    return RecordedEnding(
        event_type=event_type,
        data={"task_id": task_id},
        event_id=f"{task_id}:ended",
        status=status,
        is_error=is_error,
    )


def stacktraces(span: ReadableSpan) -> str:
    return "".join(
        str(event.attributes["exception.stacktrace"])
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    )


def error_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.ERROR
    ]


class TestCreate:
    @pytest.mark.asyncio
    async def test_exposes_exactly_the_task_tools(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        assert {tool.name for tool in tools} == {
            COMPLETE_TASK,
            PROCESS_TASK,
            REVISE_TASK,
            FAIL_TASK,
        }

    @pytest.mark.asyncio
    async def test_process_task_listing_says_what_it_takes_and_returns(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        [listed] = [tool for tool in tools if tool.name == PROCESS_TASK]
        listing = Listing.model_validate(listed, from_attributes=True)
        assert listing.description == (
            "Summarize a text and extract three keywords from it.\n\n"
            "A worker does the work asynchronously as an MCP Task."
        )
        assert listing.input_schema["properties"] == {
            "description": {
                "type": "string",
                "minLength": 1,
                "description": (
                    "The full source text to process, not a shortened version "
                    "or a reference to it."
                ),
            }
        }
        assert listing.output_schema.type == "object"
        assert listing.output_schema.required == {"summary", "keywords"}
        assert listing.output_schema.properties == {
            "summary": {"type": "string", "minLength": 1},
            "keywords": {
                "type": "array",
                "items": {"type": "string", "minLength": 1},
                "minItems": 3,
                "maxItems": 3,
            },
        }

    @pytest.mark.asyncio
    async def test_revise_task_listing_says_what_it_takes_and_returns(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        [listed] = [tool for tool in tools if tool.name == REVISE_TASK]
        listing = RevisionListing.model_validate(listed, from_attributes=True)
        assert listing.description == (
            "Revise the result of one completed process_task Task once, "
            "with feedback.\n\n"
            "A worker does the work asynchronously as an MCP Task."
        )
        assert listing.input_schema.required == ["task_id", "feedback"]
        assert listing.input_schema.properties == {
            "task_id": {"type": "string", "description": "The original Task's id."},
            "feedback": {
                "type": "string",
                "minLength": 1,
                "description": "What the revision must fix in the earlier result.",
            },
        }
        assert listing.output_schema.required == {"summary", "keywords"}

    @pytest.mark.asyncio
    async def test_revise_task_refuses_empty_feedback_before_creating_a_task(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(Instance.create()) as client:
            with pytest.raises(ToolError):
                _ = await start_revision(client, "t1", "")

        assert log_spans(capfire, CREATED_LOG) == []
        assert log_spans(capfire, "revision refused {task_id}") == []

    @pytest.mark.asyncio
    async def test_revise_task_runs_only_as_an_mcp_task(self) -> None:
        server = Instance.create()
        legacy = Client(FastMCPTransport(server), mode="legacy")

        async with legacy:
            with pytest.raises(PROTOCOL_ERROR) as refused:
                _ = await legacy.call_tool(REVISE_TASK, Payload.revise("t1", "Fix."))
        tool = await server.get_tool(REVISE_TASK)
        assert tool is not None
        with pytest.raises(ToolError) as direct:
            _ = await tool.run(Payload.revise("t1", "Fix."))

        assert "-32021" in repr(refused.value)
        assert str(direct.value) == "revise_task runs only as an MCP Task"

    @pytest.mark.asyncio
    async def test_a_revision_is_a_new_task_announced_with_its_link(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED, count=2)
            original = await completed_original(client, capfire)
            revision = await start_revision(client, original.task_id, "Shorter.")
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await hand_back(client, revision.task_id, RESULT_TWO)
            final = await ended(revision)
            reread = await ended(original)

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
            for span in log_spans(capfire, CREATED_LOG)
            if span.attributes is not None
            and span.attributes["task_id"] == revision.task_id
        ]
        assert log.attributes is not None
        assert log.attributes["revision_of"] == original.task_id
        assert error_records(capfire) == []
        assert error_logs(caplog) == []

    @pytest.mark.asyncio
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
        self, capfire: CaptureLogfire, arrange: Arrange, reason: str
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
            target, before = await arrange(client, capfire)
            refused = await start_revision(client, target)
            message = await refusal_of(refused)
            announced = await drain_with_sentinel(client, capfire, received)

        [warning] = log_spans(capfire, REFUSAL_LOG)
        assert announced == before
        assert message == f"task {target} {reason}"
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == target
        assert warning.attributes["revision_id"] == refused.task_id
        assert warning.attributes["reason"] == message
        assert warning.attributes["logfire.level_num"] == WARN
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_revision_of_a_timed_out_original_is_refused(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(Instance.create(result_timeout_seconds=1.0)) as client:
            received = await listen_through_sentinel(client)
            original = await start_task(client)
            final = await ended(original)
            refused = await start_revision(client, original.task_id)
            message = await refusal_of(refused)
            announced = await drain_with_sentinel(client, capfire, received)

        assert outcome_of(final).is_error is True
        assert message == f"task {original.task_id} {NO_RESULT}"
        assert announced == [original.task_id]
        [warning] = log_spans(capfire, REFUSAL_LOG)
        assert warning.attributes is not None
        assert warning.attributes["revision_id"] == refused.task_id
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_waiting_original_is_revised_once_it_completes(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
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
            announced = await drain_with_sentinel(client, capfire, received)

        assert message == f"task {original.task_id} {NO_RESULT}"
        assert announced == [original.task_id, later.task_id]
        [warning] = log_spans(capfire, REFUSAL_LOG)
        assert warning.attributes is not None
        assert warning.attributes["revision_id"] == early.task_id

    @pytest.mark.asyncio
    async def test_a_revision_waits_for_the_committed_result(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hold = HeldCommit(monkeypatch)
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
            original = await start_task(client)
            hold.task_id = original.task_id
            await hand_back_when_waiting(client, capfire, original.task_id)
            try:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await hold.entered.wait()
                early = await start_revision(client, original.task_id)
                message = await refusal_of(early)
            finally:
                hold.released.set()
            _ = await ended(original)
            later = await start_revision(client, original.task_id)
            await wait_created(capfire, later.task_id)
            _ = await hand_back(client, later.task_id, RESULT_TWO)
            _ = await ended(later)
            announced = await drain_with_sentinel(client, capfire, received)

        assert message == f"task {original.task_id} {NO_RESULT}"
        assert announced == [original.task_id, later.task_id]
        [warning] = log_spans(capfire, REFUSAL_LOG)
        assert warning.attributes is not None
        assert warning.attributes["revision_id"] == early.task_id

    @pytest.mark.asyncio
    async def test_a_cancellation_after_the_hand_back_refuses_a_revision(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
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

        monkeypatch.setattr(
            "fastmcp_tasks.handlers.mark_cancelled", hand_back_then_wait
        )
        async with connect(server) as client:
            received = await listen_through_sentinel(client)
            original = await start_task(client)
            await wait_created(capfire, original.task_id)
            await original.cancel()
            status = await original.status()
            refused = await start_revision(client, original.task_id)
            message = await refusal_of(refused)
            announced = await drain_with_sentinel(client, capfire, received)

        assert accepted == [True]
        assert states == [docket.ExecutionState.COMPLETED]
        assert status.status == "cancelled"
        assert message == f"task {original.task_id} {NO_RESULT}"
        assert announced == [original.task_id]
        assert len(log_spans(capfire, REFUSAL_LOG)) == 1

    @pytest.mark.asyncio
    async def test_a_revision_right_after_a_completed_read_is_admitted(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
            original = await start_task(client)
            await hand_back_when_waiting(client, capfire, original.task_id)
            final = await ended(original)
            revision = await start_revision(client, original.task_id)
            await wait_created(capfire, revision.task_id)
            _ = await hand_back(client, revision.task_id, RESULT_TWO)
            _ = await ended(revision)
            announced = await drain_with_sentinel(client, capfire, received)

        assert final.status == "completed"
        assert announced == [original.task_id, revision.task_id]

    @pytest.mark.asyncio
    async def test_a_revision_of_an_expired_original_is_refused(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        expired: list[str] = []
        lookup = docket.Docket.get_execution

        async def lost(store: docket.Docket, key: str) -> docket.Execution | None:
            if parse_task_key(key)["client_task_id"] in expired:
                return None
            return await lookup(store, key)

        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
            original = await completed_original(client, capfire)
            monkeypatch.setattr(docket.Docket, "get_execution", lost)
            expired.append(original.task_id)
            refused = await start_revision(client, original.task_id)
            message = await refusal_of(refused)
            announced = await drain_with_sentinel(client, capfire, received)

        assert message == f"task {original.task_id} {NO_RESULT}"
        assert announced == [original.task_id]
        [warning] = log_spans(capfire, REFUSAL_LOG)
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == original.task_id
        assert warning.attributes["revision_id"] == refused.task_id
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_concurrent_revisions_of_one_task_admit_exactly_one(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
            original = await completed_original(client, capfire)
            first, second = await asyncio.gather(
                start_revision(client, original.task_id),
                start_revision(client, original.task_id),
            )
            tasks = [first, second]
            outcomes = [await refusal_or_none(task, client, capfire) for task in tasks]
            announced = await drain_with_sentinel(client, capfire, received)

        refused = [message for message in outcomes if message is not None]
        assert refused == [f"task {original.task_id} was already revised"]
        assert len(announced) == 2
        assert announced[0] == original.task_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ending", ["failed", "timed-out", "cancelled"])
    async def test_an_ended_attempt_keeps_the_original_claimed(
        self, capfire: CaptureLogfire, ending: str
    ) -> None:
        timeout = 1.0 if ending == "timed-out" else EVENT_TIMEOUT
        async with connect(Instance.create(result_timeout_seconds=timeout)) as client:
            received = await listen_through_sentinel(client)
            original = await start_task(client)
            await hand_back_when_waiting(client, capfire, original.task_id)
            _ = await ended(original)
            attempt = await start_revision(client, original.task_id)
            await wait_created(capfire, attempt.task_id)
            if ending == "failed":
                _ = await hand_back_failure(client, attempt.task_id, "no")
            if ending == "cancelled":
                await attempt.cancel()
            else:
                _ = await ended(attempt)
            again = await start_revision(client, original.task_id)
            message = await refusal_of(again)
            announced = await drain_with_sentinel(client, capfire, received)

        assert message == f"task {original.task_id} was already revised"
        assert announced == [original.task_id, attempt.task_id]

    @pytest.mark.asyncio
    async def test_a_revision_cancelled_while_queued_claims_nothing(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conflicting_docket_environment(monkeypatch)
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen_through_sentinel(client)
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
            announced = await drain_with_sentinel(client, capfire, received)

        assert queued.task_id not in announced
        assert announced == [
            original.task_id,
            *[filler.task_id for filler in fillers],
            retry.task_id,
        ]

    @pytest.mark.asyncio
    async def test_offers_the_created_and_the_ending_events(self) -> None:
        async with connect(Instance.create()) as client:
            offered = await client.session.send_request(
                models.ListEventsRequest(params=models.ListEventsParams()),
                models.ListEventsResult,
            )

        assert {event.name for event in offered.events} == EVENT_NAMES

    @pytest.mark.asyncio
    @pytest.mark.parametrize("name", sorted(EVENT_NAMES))
    async def test_an_event_refuses_subscription_arguments(self, name: str) -> None:
        arguments: dict[str, JsonValue] = {"x": "y"}
        async with connect(Instance.create()) as client:
            with pytest.raises(PROTOCOL_ERROR) as refused:
                await settled(
                    client.session.send_request(
                        models.PollEventsRequest(
                            params=models.PollEventsParams(
                                name=name, arguments=arguments
                            )
                        ),
                        models.PollEventsResult,
                    )
                )

        assert "-32602" in repr(refused.value)
        assert f"{name} takes no arguments" in str(refused.value)

    @pytest.mark.asyncio
    async def test_process_task_announces_itself_and_returns_the_handed_back_result(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back(client, task.task_id)
            final = await ended(task)
            repeated = await hand_back(client, task.task_id)

        assert occurrence.event_id == task.task_id
        assert TaskCreated.parse(occurrence) == TaskCreated(
            task_id=task.task_id, description=TEXT
        )
        assert accepted.is_error is False
        assert final.status == "completed"
        assert outcome_of(final).structured_content == RESULT
        assert len(log_spans(capfire, "task completed {task_id}")) == 1
        assert repeated.is_error is True

    @pytest.mark.asyncio
    async def test_fail_task_ends_the_task_with_exactly_its_message(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back_failure(client, task.task_id, "model refused")
            final = await ended(task)
            repeated = await hand_back_failure(client, task.task_id, "again")

        [log] = log_spans(capfire, "task errored {task_id}")
        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "model refused"
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.level_num"] == WARN
        assert [span.name for span in error_records(capfire)] == [
            f"tools/call {FAIL_TASK}"
        ]
        assert [exception_types(span) for span in error_records(capfire)] == [[]]
        assert error_logs(caplog) == []
        assert repeated.is_error is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("failing", "message"),
        [(False, "task completed {task_id}"), (True, "task errored {task_id}")],
        ids=["complete", "fail"],
    )
    async def test_hand_back_resolves_the_waiter_on_the_servers_loop_thread(
        self, monkeypatch: pytest.MonkeyPatch, *, failing: bool, message: str
    ) -> None:
        """A future is resolved only on the thread that runs its loop."""
        resolving_threads: list[int] = []

        def record_thread(text: str, *, task_id: str) -> None:
            if text == message and task_id:
                resolving_threads.append(threading.get_ident())

        monkeypatch.setattr(server_logfire, "info", record_thread)
        monkeypatch.setattr(server_logfire, "warning", record_thread)
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = (
                await hand_back_failure(client, task.task_id, "model refused")
                if failing
                else await hand_back(client, task.task_id)
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert final.status == "completed"
        assert resolving_threads == [threading.get_ident()]

    @pytest.mark.asyncio
    async def test_a_task_without_a_hand_back_ends_at_the_bound(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(Instance.create(result_timeout_seconds=0.05)) as client:
            task = await start_task(client)
            final = await ended(task)
            late = await hand_back(client, task.task_id)

        [log] = log_spans(capfire, "task timed out {task_id}")
        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "no result within 0.05s"
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.level_num"] == WARN
        assert [exception_types(span) for span in error_records(capfire)] == [[]]
        assert error_logs(caplog) == []
        assert late.is_error is True

    @pytest.mark.asyncio
    async def test_a_cancelled_task_stops_waiting_and_emits_nothing_more(
        self, capfire: CaptureLogfire
    ) -> None:
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            started = await listen(client, TASK_CREATED)
            received = await listen(client, TASK_CREATED, count=2)
            task = await start_task(client)
            [first] = await asyncio.wait_for(started, EVENT_TIMEOUT)
            await task.cancel()
            await wait_for_worker_span(capfire)
            status = await task.status()
            late = await hand_back(client, task.task_id)
            sentinel = await start_task(client)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
            outcomes = [name for name in OUTCOME_LOGS if log_spans(capfire, name)]
            _ = await hand_back(client, sentinel.task_id)
            _ = await ended(sentinel)

        assert first.event_id == task.task_id
        assert status.status == "cancelled"
        assert late.is_error is True
        assert [o.event_id for o in occurrences] == [task.task_id, sentinel.task_id]
        assert outcomes == []

    @pytest.mark.asyncio
    async def test_a_task_is_logged_and_waiting_before_its_event_is_emitted(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        logged_at_emit: list[int] = []

        @final
        class RecordingEvents(EventsExtension):
            @override
            async def emit(
                self,
                payload: BaseModel,
                *,
                event_id: str | None = None,
                timestamp: datetime | None = None,
                meta: dict[str, JsonValue] | None = None,
            ) -> None:
                if isinstance(payload, TaskCreated):
                    logged_at_emit.append(len(log_spans(capfire, CREATED_LOG)))
                await super().emit(
                    payload, event_id=event_id, timestamp=timestamp, meta=meta
                )

        monkeypatch.setattr(
            "mcp_harness.mcp_server.server.EventsExtension", RecordingEvents
        )
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            first_seen = await listen(client, TASK_CREATED)
            received = await listen(client, TASK_CREATED, count=2)
            first = await start_task(client)
            [announced] = await asyncio.wait_for(first_seen, EVENT_TIMEOUT)
            task = await start_task(client)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back(client, occurrences[1].event_id)
            _ = await hand_back(client, first.task_id)
            _ = await ended(task)
            _ = await ended(first)

        assert announced.event_id == first.task_id
        assert logged_at_emit == [1, 2]
        assert accepted.is_error is False

    @pytest.mark.asyncio
    async def test_a_handed_back_result_is_announced_as_completed_once(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)
            await recorder.wait_for([task.task_id])

        [log] = logs(capfire, "task ended {task_id}")
        creating = server_span(capfire, "tools/call")
        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_COMPLETED, "completed", is_error=False
        )
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["outcome"] == "completed"
        assert descends_from(capfire, log, creating)
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_failed_hand_back_is_announced_as_failed(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            _ = await hand_back_failure(client, task.task_id, "model refused")
            _ = await ended(task)
            await recorder.wait_for([task.task_id])

        [log] = logs(capfire, "task ended {task_id}")
        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_FAILED, "completed", is_error=True
        )
        assert log.attributes is not None
        assert log.attributes["outcome"] == "failed"
        assert log.attributes["logfire.level_num"] == INFO

    @pytest.mark.asyncio
    async def test_a_task_that_times_out_is_announced_as_failed(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder, server = recording_server(monkeypatch, 0.05)
        async with connect(server) as client:
            task = await start_task(client)
            _ = await ended(task)
            await recorder.wait_for([task.task_id])

        [log] = logs(capfire, "task ended {task_id}")
        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_FAILED, "completed", is_error=True
        )
        assert log.attributes is not None
        assert log.attributes["outcome"] == "failed"
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_cancelled_task_is_announced_as_cancelled_once(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            await task.cancel()
            await recorder.wait_for([task.task_id])
            await wait_for_worker_span(capfire)

        [log] = logs(capfire, "task ended {task_id}")
        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_CANCELLED, "cancelled", is_error=None
        )
        assert log.attributes is not None
        assert log.attributes["outcome"] == "cancelled"
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_task_cancelled_while_queued_is_announced_as_cancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            first_ten = await listen(client, TASK_CREATED, count=10)
            tasks = [await start_task(client) for _ in range(10)]
            await settled(first_ten)
            queued = await start_task(client)
            await queued.cancel()
            await recorder.wait_for([queued.task_id])
            for task in tasks:
                _ = await hand_back(client, task.task_id)
            await recorder.wait_for([task.task_id for task in tasks])

        assert only_ending(recorder, queued.task_id) == expected_ending(
            queued.task_id, TASK_CANCELLED, "cancelled", is_error=None
        )
        assert [only_ending(recorder, t.task_id) for t in tasks] == [
            expected_ending(t.task_id, TASK_COMPLETED, "completed", is_error=False)
            for t in tasks
        ]

    @pytest.mark.asyncio
    async def test_a_failing_watcher_leaves_the_watched_tasks_announced(
        self,
        capfire: CaptureLogfire,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        faults = LookupFaults()
        monkeypatch.setattr(
            "mcp_harness.mcp_server.server.Docket", faults.docket(monkeypatch)
        )
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED, count=2)
            watched = await start_task(client)
            subscribed = faults.subscribed[watched.task_id]
            await settled(subscribed.wait())
            faults.armed = True
            unwatched = await start_task(client)
            await settled(faults.failed.wait())
            await settled(received)
            _ = await hand_back(client, watched.task_id)
            _ = await hand_back(client, unwatched.task_id)
            _ = await ended(watched)
            _ = await ended(unwatched)
            await recorder.wait_for([watched.task_id])

        [warning] = logs(capfire, "task ending unwatched {task_id}")
        remaining = [span for span in error_records(capfire) if span != warning]
        assert only_ending(recorder, watched.task_id) == expected_ending(
            watched.task_id, TASK_COMPLETED, "completed", is_error=False
        )
        assert unwatched.task_id not in recorder.records
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == unwatched.task_id
        assert warning.attributes["logfire.level_num"] == WARN
        assert exception_types(warning) == [
            f"{InjectedLookupError.__module__}.{InjectedLookupError.__qualname__}"
        ]
        assert remaining == []
        assert not [r for r in caplog.records if "failed; restarting" in r.getMessage()]

    @pytest.mark.asyncio
    async def test_a_task_the_stopping_server_no_longer_knows_is_not_announced(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reads = FailingStatusReads(INVALID_PARAMS, "Task gone not found")
        monkeypatch.setattr("mcp_harness.mcp_server.server.tasks_get", reads.read)
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)
            await settled(reads.attempted.wait())

        assert logs(capfire, "task ending unwatched {task_id}") == []
        assert logs(capfire, "task ended {task_id}") == []
        assert task.task_id not in recorder.records
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_an_unexpected_status_read_failure_is_a_warning(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reads = FailingStatusReads(INTERNAL_ERROR, "status read broke")
        monkeypatch.setattr("mcp_harness.mcp_server.server.tasks_get", reads.read)
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)
            await settled(reads.attempted.wait())

        [warning] = logs(capfire, "task ending unwatched {task_id}")
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == task.task_id
        assert warning.attributes["logfire.level_num"] == WARN
        assert exception_types(warning) == ["mcp.shared.exceptions.MCPError"]
        assert task.task_id not in recorder.records

    @pytest.mark.asyncio
    async def test_a_stopping_server_records_nothing_for_the_tasks_it_ends(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(Instance.create(result_timeout_seconds=0.05)) as client:
            tasks = [await start_task(client) for _ in range(12)]

        assert len(tasks) == 12
        assert logs(capfire, "task ending unwatched {task_id}") == []
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_task_that_ended_before_its_watcher_started_is_announced(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        held = HeldLookups()
        monkeypatch.setattr("mcp_harness.mcp_server.server.Docket", held.docket())
        recorder, server = recording_server(monkeypatch)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            await settled(received)
            _ = await hand_back(client, task.task_id)
            final = await ended(task)
            held.released.set()
            await recorder.wait_for([task.task_id])

        assert final.status == "completed"
        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_COMPLETED, "completed", is_error=False
        )

    @pytest.mark.asyncio
    async def test_each_server_keeps_its_own_tasks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        first_recorder, first_server = recording_server(monkeypatch)
        second_recorder, second_server = recording_server(monkeypatch)
        async with connect(first_server) as first, connect(second_server) as second:
            received = await listen(first, TASK_CREATED)
            task = await start_task(first)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            other_received = await listen(second, TASK_CREATED)
            other = await start_task(second)
            await settled(other_received)
            foreign = ToolTask(second, PROCESS_TASK, task.create_result)
            with pytest.raises(PROTOCOL_ERROR) as unknown:
                _ = await foreign.status()
            _ = await hand_back(first, task.task_id)
            _ = await hand_back(second, other.task_id)
            _ = await ended(task)
            _ = await ended(other)
            await first_recorder.wait_for([task.task_id])
            await second_recorder.wait_for([other.task_id])

        assert occurrence.event_id == task.task_id
        assert "-32602" in repr(unknown.value)
        assert f"Task {task.task_id} not found" in str(unknown.value)
        assert list(first_recorder.records) == [task.task_id]
        assert list(second_recorder.records) == [other.task_id]
        assert only_ending(first_recorder, task.task_id) == expected_ending(
            task.task_id, TASK_COMPLETED, "completed", is_error=False
        )
        assert only_ending(second_recorder, other.task_id) == expected_ending(
            other.task_id, TASK_COMPLETED, "completed", is_error=False
        )

    @pytest.mark.asyncio
    async def test_ignores_inherited_docket_settings(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        conflicting_docket_environment(monkeypatch)
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)

        [worker] = finished(capfire, "tool:process_task@")
        [add] = finished(capfire, "docket.add")
        assert occurrence.event_id == task.task_id
        assert task.create_result.ttl_ms == 900_000
        assert worker.parent is not None
        assert worker.parent.span_id == span_context(add).span_id

    @pytest.mark.asyncio
    async def test_an_eleventh_task_waits_for_a_free_slot(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conflicting_docket_environment(monkeypatch)
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            first_ten = await listen(client, TASK_CREATED, count=10)
            all_eleven = await listen(client, TASK_CREATED, count=11)
            tasks = [await start_task(client) for _ in range(10)]
            announced = await asyncio.wait_for(first_ten, EVENT_TIMEOUT)
            eleventh = await start_task(client)
            await asyncio.sleep(SLOT_SETTLE_SECONDS)
            queued = await eleventh.status()
            announced_early = all_eleven.done()
            not_waiting = await hand_back(client, eleventh.task_id)
            _ = await hand_back(client, tasks[0].task_id)
            occurrences = await asyncio.wait_for(all_eleven, EVENT_TIMEOUT)
            for task in [*tasks[1:], eleventh]:
                _ = await hand_back(client, task.task_id)

        assert len(announced) == 10
        assert queued.status == "working"
        assert announced_early is False
        assert not_waiting.is_error is True
        assert occurrences[10].event_id == eleventh.task_id

    @pytest.mark.asyncio
    async def test_process_task_runs_only_as_an_mcp_task(self) -> None:
        server = Instance.create()
        legacy = Client(FastMCPTransport(server), mode="legacy")

        async with legacy:
            with pytest.raises(PROTOCOL_ERROR) as refused:
                _ = await legacy.call_tool(PROCESS_TASK, Payload.process("Some text."))
        tool = await server.get_tool(PROCESS_TASK)
        assert tool is not None
        with pytest.raises(ToolError) as direct:
            _ = await tool.run(Payload.process("Some text."))

        assert "-32021" in repr(refused.value)
        assert str(direct.value) == "process_task runs only as an MCP Task"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("tool", "arguments"),
        [
            (COMPLETE_TASK, Payload.complete("nope", RESULT_ONE)),
            (FAIL_TASK, Payload.fail("nope", "message")),
        ],
        ids=["complete_task", "fail_task"],
    )
    async def test_handing_back_an_unknown_task_is_a_tool_error_result(
        self,
        tool: str,
        arguments: dict[str, JsonValue],
        capfire: CaptureLogfire,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with connect(Instance.create()) as client:
            with pytest.raises(ToolError) as raised:
                _ = await client.call_tool(tool, arguments)

        span = server_span(capfire, f"tools/call {tool}")
        assert str(raised.value) == "task nope is not waiting"
        assert exception_types(span) == []
        assert error_logs(caplog) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "keywords",
        [["a", "b"], ["a", "b", "c", "d"]],
        ids=["two_keywords", "four_keywords"],
    )
    async def test_complete_task_rejects_an_invalid_result_and_the_task_keeps_waiting(
        self, keywords: list[str]
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            keyword_values: list[JsonValue] = [*keywords]
            result: dict[str, JsonValue] = {"summary": "s", "keywords": keyword_values}
            arguments: dict[str, JsonValue] = {
                "task_id": task.task_id,
                "result": result,
            }
            with pytest.raises(ToolError):
                _ = await client.call_tool(COMPLETE_TASK, arguments)
            waiting = await task.status()
            accepted = await hand_back(client, task.task_id, RESULT_ONE)
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert waiting.status == "working"
        assert accepted.is_error is False
        assert outcome_of(final).structured_content == RESULT_ONE

    @pytest.mark.asyncio
    async def test_an_unexpected_tool_failure_records_an_exception(
        self,
        capfire: CaptureLogfire,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def broken_complete(_self: Waiters, _task_id: str, _result: TaskResult) -> bool:
            msg = "waiters down"
            raise RuntimeError(msg)

        monkeypatch.setattr(Waiters, "complete", broken_complete)
        async with connect(Instance.create()) as client:
            with pytest.raises(ToolError, match="waiters down"):
                _ = await client.call_tool(
                    COMPLETE_TASK, Payload.complete("any", RESULT_ONE)
                )

        span = server_span(capfire, f"tools/call {COMPLETE_TASK}")
        assert exception_types(span) == ["fastmcp.exceptions.ToolError"]
        assert "RuntimeError: waiters down" in stacktraces(span)
        assert error_logs(caplog) == ["Error calling tool 'complete_task'"]

    @pytest.mark.asyncio
    async def test_lists_both_skills_with_distinct_metadata(self) -> None:
        client = skills_client()
        async with client:
            skills = await client.list_skills()

        listed = {skill.uri: skill.frontmatter for skill in skills}
        assert {uri: frontmatter.name for uri, frontmatter in listed.items()} == {
            skill_uri(TASK_SKILL): TASK_SKILL,
            skill_uri(CONVERSATION_SKILL): CONVERSATION_SKILL,
        }
        descriptions = [frontmatter.description for frontmatter in listed.values()]
        assert all(descriptions)
        assert len(set(descriptions)) == len(descriptions)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("name", "uri"),
        [
            (TASK_SKILL, skill_uri(TASK_SKILL)),
            (CONVERSATION_SKILL, skill_uri(CONVERSATION_SKILL)),
        ],
        ids=[TASK_SKILL, CONVERSATION_SKILL],
    )
    async def test_serves_the_shipped_skill_file(self, name: str, uri: str) -> None:
        client = skills_client()
        async with client:
            skill = await client.read_skill(uri)

        shipped = (SKILLS_DIR / name / SKILL_FILE).read_bytes()
        assert skill.files[SKILL_FILE] == shipped

    @pytest.mark.asyncio
    async def test_each_skill_names_the_tools_it_sits_beside(self) -> None:
        client = skills_client()
        async with client:
            tools = await client.list_tools()
            bodies = {
                skill.uri: (await client.read_skill(skill.uri)).files[SKILL_FILE]
                for skill in await client.list_skills()
            }

        unnamed = [
            (uri, tool.name)
            for uri, body in bodies.items()
            for tool in tools
            if f"`{tool.name}`".encode() not in body
        ]
        assert bodies
        assert unnamed == []
