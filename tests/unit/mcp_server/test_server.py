import asyncio
import threading
from collections import defaultdict
from datetime import datetime
from functools import partial
from typing import Final, final, override

import logfire as server_logfire
import pytest
from docket import Docket, Execution
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.skills import SkillsClientExtension
from fastmcp.tools import ToolResult
from fastmcp_events import EventsClientExtension, EventsExtension, models
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.models import GetTaskResult
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, ToolAnnotations
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from pydantic import BaseModel, JsonValue, TypeAdapter

from mcp_harness.contract import (
    CLAIM_TASK,
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    PROTOCOL_ERROR,
    SKILL_FILE,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_CREATED,
    TASK_FAILED,
    Payload,
    TaskCreated,
    TaskResult,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.server import SKILLS_DIR, Waiters
from tests.conftest import EVENT_TIMEOUT, connect, listen, requester
from tests.spans import (
    attribute_levels,
    descends_from,
    error_records,
    exception_types,
    finished,
    logs,
    server_span,
    span_context,
)
from tests.support.server_agent import CONVERSATION_SKILL, TASK_SKILL, skill_uri
from tests.support.tasks import (
    RESULT,
    TEXT,
    TOOL_NAMES,
    claim,
    conflicting_docket_environment,
    ended,
    error_logs,
    expected_ending,
    hand_back,
    hand_back_failure,
    only_ending,
    outcome_of,
    recording_server,
    settled,
    start_task,
    text_of,
)

CREATED_DATA = TypeAdapter(dict[str, JsonValue])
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


TOOL_ANNOTATIONS: Final = {
    PROCESS_TASK: ToolAnnotations(
        read_only_hint=False, destructive_hint=False, open_world_hint=False
    ),
    CLAIM_TASK: ToolAnnotations(
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=True,
        open_world_hint=False,
    ),
    COMPLETE_TASK: ToolAnnotations(
        read_only_hint=False,
        destructive_hint=True,
        idempotent_hint=False,
        open_world_hint=False,
    ),
    FAIL_TASK: ToolAnnotations(
        read_only_hint=False,
        destructive_hint=True,
        idempotent_hint=False,
        open_world_hint=False,
    ),
}


class OutputSchema(BaseModel):
    type: str
    required: set[str]
    properties: dict[str, JsonValue]


class InputListing(BaseModel):
    input_schema: dict[str, JsonValue]


class Listing(BaseModel):
    description: str
    input_schema: dict[str, JsonValue]
    output_schema: OutputSchema


def undescribed_properties(schema: dict[str, JsonValue]) -> list[str]:
    properties = schema.get("properties")
    if not isinstance(properties, dict):
        return []
    return [
        name
        for name, each in properties.items()
        if not isinstance(each, dict) or each.get("description") in (None, "")
    ]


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


def stacktraces(span: ReadableSpan) -> str:
    return "".join(
        str(event.attributes["exception.stacktrace"])
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    )


class TestCreate:
    @pytest.mark.asyncio
    async def test_exposes_exactly_the_task_tools(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        assert {tool.name for tool in tools} == TOOL_NAMES

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool", list(TOOL_ANNOTATIONS), ids=str)
    async def test_lists_each_tool_with_what_a_call_does(self, tool: str) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        [listed] = [each for each in tools if each.name == tool]
        assert listed.annotations == TOOL_ANNOTATIONS[tool]

    @pytest.mark.asyncio
    async def test_lists_only_the_processing_tool_to_a_client_that_is_no_worker(
        self,
    ) -> None:
        async with requester(Instance.create()) as client:
            tools = await client.list_tools()

        assert [tool.name for tool in tools] == [PROCESS_TASK]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool", [CLAIM_TASK, COMPLETE_TASK, FAIL_TASK], ids=str)
    async def test_a_worker_tool_leaves_the_task_of_a_client_that_is_no_worker_alone(
        self, tool: str, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with requester(server) as client, connect(server) as worker:
            created = await listen(worker, TASK_CREATED)
            task = await start_task(client)
            [announced] = await asyncio.wait_for(created, EVENT_TIMEOUT)
            arguments = {
                CLAIM_TASK: Payload.claim(task.task_id, "intruder"),
                COMPLETE_TASK: Payload.complete(task.task_id, RESULT_ONE),
                FAIL_TASK: Payload.fail(task.task_id, "message"),
            }[tool]
            refusal = await client.call_tool(tool, arguments, raise_on_error=False)
            claimed = await claim(worker, task.task_id, "worker")
            accepted = await hand_back(worker, task.task_id, claimant="worker")
            final = await ended(task)

        [refused] = logs(capfire, "worker tool refused {tool}")
        attributes = refused.attributes or {}
        assert announced.event_id == task.task_id
        assert claimed == "granted"
        assert refusal.is_error is True
        assert text_of(refusal) == f"{tool} is for workers only"
        assert [attributes.get(name) for name in ("tool", "logfire.level_num")] == [
            tool,
            INFO,
        ]
        assert exception_types(refused) == []
        assert accepted.is_error is False
        assert outcome_of(final).structured_content == RESULT
        assert error_logs(caplog) == []

    @pytest.mark.asyncio
    async def test_process_task_listing_says_what_it_takes_and_returns(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        [listed] = [tool for tool in tools if tool.name == PROCESS_TASK]
        listing = Listing.model_validate(listed, from_attributes=True)
        assert listing.description == (
            "Summarize a text and extract three keywords from it.\n\n"
            "A worker does the work, and the call returns its result."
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
            "summary": {
                "type": "string",
                "minLength": 1,
                "description": "One sentence that summarizes the text.",
            },
            "keywords": {
                "type": "array",
                "items": {"type": "string", "minLength": 1},
                "minItems": 3,
                "maxItems": 3,
                "description": "Exactly three keywords for the text.",
            },
        }

    @pytest.mark.asyncio
    async def test_describes_every_parameter_of_every_tool(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        listings = {
            tool.name: InputListing.model_validate(tool, from_attributes=True)
            for tool in tools
        }
        assert {
            name: undescribed_properties(each.input_schema)
            for name, each in listings.items()
        } == {name: [] for name in listings}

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
        assert CREATED_DATA.validate_json(
            occurrence.model_dump_json(include={"data"})
        ) == {"data": {"task_id": task.task_id, "description": TEXT}}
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

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "model refused"
        assert attribute_levels(capfire, "task errored {task_id}", "task_id") == [
            (task.task_id, WARN, True)
        ]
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

        def record_thread(text: str, *, task_id: str, **_: str) -> None:
            if text in ("task claimed {task_id}", message) and task_id:
                resolving_threads.append(threading.get_ident())

        monkeypatch.setattr(server_logfire, "info", record_thread)
        monkeypatch.setattr(server_logfire, "warning", record_thread)
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await claim(client, task.task_id, "worker")
            accepted = (
                await hand_back_failure(
                    client, task.task_id, "model refused", claimant="worker"
                )
                if failing
                else await hand_back(client, task.task_id, claimant="worker")
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert final.status == "completed"
        assert resolving_threads == [threading.get_ident()] * 2

    @pytest.mark.asyncio
    async def test_a_task_without_a_hand_back_ends_at_the_bound(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(Instance.create(result_timeout_seconds=0.05)) as client:
            task = await start_task(client)
            final = await ended(task)
            late = await hand_back(client, task.task_id)

        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "no result within 0.05s"
        assert attribute_levels(capfire, "task timed out {task_id}", "task_id") == [
            (task.task_id, WARN, True)
        ]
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

        assert only_ending(recorder, task.task_id) == expected_ending(
            task.task_id, TASK_FAILED, "completed", is_error=True
        )
        assert attribute_levels(capfire, "task ended {task_id}", "outcome") == [
            ("failed", INFO, True)
        ]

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
        assert attribute_levels(
            capfire, "task ended without state {task_id}", "task_id"
        ) == [(task.task_id, INFO, True)]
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
    async def test_a_stopping_server_records_no_warning_or_error_for_the_tasks_it_ends(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(Instance.create(result_timeout_seconds=0.05)) as client:
            for _ in range(12):
                _ = await start_task(client)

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
    async def test_a_plain_call_outside_http_without_a_result_is_a_tool_error(
        self, capfire: CaptureLogfire
    ) -> None:
        server = Instance.create(result_timeout_seconds=0.05)
        plain = Client(FastMCPTransport(server), mode="legacy")
        async with plain:
            called = await asyncio.wait_for(
                plain.call_tool(
                    PROCESS_TASK, Payload.process(TEXT), raise_on_error=False
                ),
                EVENT_TIMEOUT,
            )

        assert (called.is_error, text_of(called)) == (
            True,
            "no result within 0.05s",
        )
        assert {span.kind for span in error_records(capfire)} <= {SpanKind.CLIENT}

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
        [refused] = logs(capfire, "hand-back refused {task_id}")
        attributes = refused.attributes or {}
        assert [
            attributes.get(name)
            for name in ("task_id", "tool", "outcome", "logfire.level_num")
        ] == ["nope", tool, "not_waiting", INFO]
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
        def broken_hand_back(_self: Waiters, *_: TaskResult | str | None) -> ToolResult:
            msg = "waiters down"
            raise RuntimeError(msg)

        monkeypatch.setattr(Waiters, "hand_back", broken_hand_back)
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
