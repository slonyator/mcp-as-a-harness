import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final, Literal

import pytest
from fastmcp import FastMCP
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue

from mcp_harness.client import gateway
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.gateway import UNREACHABLE, Snapshot, TaskServer
from mcp_harness.client.review import Reviewer
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.spans import logs
from tests.support.client import (
    WARN,
    FastPolls,
    ScriptedReview,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import STALL_TIMEOUT, session_on
from tests.support.tasks import (
    CREATED,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
)
from tests.support.unreachable import REJECTED, Rejecting, Unanswered

REVIEW_FAILED: Final = "review failed {task_id}"
REVISION_FAILED: Final = "revision failed {task_id}"
FEEDBACK: Final = "Name both."


@dataclass(frozen=True, slots=True)
class Tracked:
    """A tracked, still waiting original and what coordinates it."""

    mcp: FastMCP[None]
    server: TaskServer
    client: InMemoryClient
    coordinator: Coordinator
    task_id: str


@asynccontextmanager
async def tracked(scripted: ScriptedReview) -> AsyncGenerator[Tracked]:
    mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    with tolerate_unclosed_push_stream():
        async with (
            connect(mcp) as client,
            Session(lambda: connect(mcp), attempts=1) as session,
            ending_tasks(mcp),
        ):
            server = TaskServer(session, sleep=FastPolls())
            coordinator = Coordinator(server, Reviewer(scripted.model))
            task_id = await server.start(TEXT)
            coordinator.track(task_id, TEXT)
            yield Tracked(mcp, server, client, coordinator, task_id)


@asynccontextmanager
async def under_review(
    capfire: CaptureLogfire, scripted: ScriptedReview
) -> AsyncGenerator[tuple[Tracked, asyncio.Task[Snapshot]]]:
    """A completed original whose held review has been asked."""
    async with tracked(scripted) as t:
        settling = asyncio.create_task(settled(t.coordinator, t.task_id))
        await hand_back_when_waiting(t.client, capfire, t.task_id)
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await scripted.entered.wait()
        yield t, settling


async def settled(coordinator: Coordinator, task_id: str) -> Snapshot:
    delivered: list[Snapshot] = []
    await coordinator.settle(task_id, delivered.append)
    [snapshot] = delivered
    return snapshot


async def outcome(settling: asyncio.Task[Snapshot]) -> Snapshot:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await settling


def revision_of(capfire: CaptureLogfire, task_id: str) -> str:
    [revision] = [each for each in logged_task_ids(capfire, CREATED) if each != task_id]
    return revision


def cancelled(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="cancelled")


def attributes(records: list[ReadableSpan]) -> list[tuple[AttributeValue | None, ...]]:
    return [
        tuple(
            (record.attributes or {}).get(name)
            for name in ("logfire.level_num", "task_id", "reason", "revision_id")
        )
        for record in records
    ]


class TestTrack:
    @pytest.mark.asyncio
    async def test_a_text_that_failed_in_an_outage_stays_failed(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                held = await serve_holding(mcp)
                async with (
                    session_on(mcp, timeout=STALL_TIMEOUT) as session,
                    Session.http(mcp.url, EventsClientExtension()) as client,
                ):
                    server = TaskServer(session, sleep=FastPolls())
                    coordinator = Coordinator(server, Reviewer("test"))
                    task_id = await server.start(TEXT)
                    coordinator.track(task_id, TEXT)
                    held.hold("tasks/get")
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await settled(coordinator, task_id)
                    held.release()
                    read = await coordinator.read(task_id)
                    server_read = await server.read(task_id)
                    await cancel_task(client, task_id)

        failed = Snapshot(task_id=task_id, status="failed", error=UNREACHABLE)
        assert server_read.status == "working"
        assert snapshot == failed
        assert read == failed


class TestSettle:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("ending", ["failed", "cancelled"])
    async def test_an_original_without_a_result_is_not_reviewed(
        self, capfire: CaptureLogfire, ending: Literal["failed", "cancelled"]
    ) -> None:
        scripted = ScriptedReview()
        async with tracked(scripted) as t:
            if ending == "failed":
                await hand_back_failure_when_waiting(t.client, capfire, t.task_id, "no")
            else:
                await cancel_task(t.client, t.task_id)
            async with asyncio.timeout(EVENT_TIMEOUT):
                snapshot = await settled(t.coordinator, t.task_id)

        error = "no" if ending == "failed" else None
        assert snapshot == Snapshot(task_id=t.task_id, status=ending, error=error)
        assert scripted.prompts == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", ["failed", "rejected-start"])
    async def test_a_failed_revision_fails_the_text(
        self, capfire: CaptureLogfire, failure: Literal["failed", "rejected-start"]
    ) -> None:
        scripted = ScriptedReview(FEEDBACK, held=True)
        revision = None
        async with under_review(capfire, scripted) as (t, settling):
            if failure == "rejected-start":
                t.mcp.add_middleware(Rejecting("tools/call"))
            scripted.release.set()
            if failure == "failed":
                await wait_for_logs(capfire, CREATED, 2)
                revision = revision_of(capfire, t.task_id)
                await hand_back_failure_when_waiting(t.client, capfire, revision, "no")
            snapshot = await outcome(settling)

        reason = "no" if failure == "failed" else REJECTED
        assert snapshot == Snapshot(
            task_id=t.task_id, status="failed", error=f"revision failed: {reason}"
        )
        assert attributes(logs(capfire, REVISION_FAILED)) == [
            (WARN, t.task_id, reason, revision)
        ]

    @pytest.mark.asyncio
    async def test_an_unexpected_error_delivers_the_stored_outcome_and_passes_through(
        self,
    ) -> None:
        rejecting = RejectTaskReads()
        delivered: list[Snapshot] = []
        async with tracked(ScriptedReview()) as t:
            t.mcp.add_middleware(rejecting)
            rejecting.armed = True
            with pytest.raises(Exception, match="bad params for test") as raised:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await t.coordinator.settle(t.task_id, delivered.append)
            rejecting.armed = False
            read = await t.coordinator.read(t.task_id)

        assert type(raised.value).__name__ == "MCPError"
        assert delivered == [
            Snapshot(task_id=t.task_id, status="failed", error="bad params for test")
        ]
        assert read is delivered[0]


class TestRead:
    @pytest.mark.asyncio
    async def test_a_failed_review_reads_as_failed(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedReview(error=RuntimeError("model down"))
        async with tracked(scripted) as t:
            await hand_back_when_waiting(t.client, capfire, t.task_id)
            async with asyncio.timeout(EVENT_TIMEOUT):
                snapshot = await settled(t.coordinator, t.task_id)
            read = await t.coordinator.read(t.task_id)

        failed = Snapshot(
            task_id=t.task_id, status="failed", error="review failed: model down"
        )
        assert snapshot == failed
        assert read == failed
        [warning] = logs(capfire, REVIEW_FAILED)
        assert attributes([warning]) == [(WARN, t.task_id, "model down", None)]
        assert not warning.events


class TestCancel:
    @pytest.mark.asyncio
    async def test_during_the_review_ends_cancelled(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedReview(FEEDBACK, held=True)
        async with under_review(capfire, scripted) as (t, settling):
            await t.coordinator.cancel(t.task_id)
            snapshot = await outcome(settling)
            read = await t.coordinator.read(t.task_id)

        assert snapshot == cancelled(t.task_id)
        assert read == cancelled(t.task_id)
        assert logged_task_ids(capfire, CREATED) == [t.task_id]
        assert logs(capfire, REVIEW_FAILED) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", ["answered", "lost"])
    async def test_during_the_start_of_a_revision_ends_cancelled(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        answer: Literal["answered", "lost"],
    ) -> None:
        if answer == "lost":
            monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", 0.3)
        scripted = ScriptedReview(FEEDBACK, held=True)
        held = Unanswered()
        async with under_review(capfire, scripted) as (t, settling):
            t.mcp.add_middleware(held)
            held.hold("tools/call", 1)
            scripted.release.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await held.held.wait()
            await t.coordinator.cancel(t.task_id)
            if answer == "answered":
                held.release()
            snapshot = await outcome(settling)
            revisions: list[str] = []
            if answer == "answered":
                revision = revision_of(capfire, t.task_id)
                revisions.append((await t.server.read(revision)).status)
            held.release()

        assert snapshot == cancelled(t.task_id)
        assert revisions == (["cancelled"] if answer == "answered" else [])
        assert held.seen["tools/call"] == 1
        assert logs(capfire, REVISION_FAILED) == []
