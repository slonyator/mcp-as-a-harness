"""A completed result is reviewed, and the posted text ends with one outcome."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import logfire
import pytest
from logfire.testing import CaptureLogfire
from pydantic import JsonValue, TypeAdapter

from mcp_harness.client.gateway import Snapshot
from tests.conftest import EVENT_TIMEOUT
from tests.spans import descends_from, error_records, logs
from tests.support.client import (
    ScriptedReview,
    StartTaskModel,
    instrumentation_undone,
    wait_for_logs,
)
from tests.support.following import Rig, post, rig
from tests.support.revisions import RESULT_TWO
from tests.support.server_agent import RESULT

pytestmark = pytest.mark.asyncio
TEXT: Final = "MCP lets agents share tools, events and skills through one server."
FEEDBACK: Final = "Name the server."
ENDINGS_FOLLOWED: Final = "task endings followed {event_type}"
SUBSCRIBED: Final = "subscribed to {event_type}"
WAIT: Final = "task wait {task_id}"
REVIEW: Final = "task review {task_id}"
REQUESTED: Final = "revision requested {task_id}"
STARTED: Final = "revision started {task_id}"
OUTCOME: Final = "task result {task_id}"
EVENT_TASK: Final = "event agent task {task_id}"
SKILL: Final = "skill loaded {skill_uri} for {task_id}"
STOPPED: Final = "task stopped {task_id}"
PROMPT: Final = TypeAdapter(dict[str, str])
REVISED: Final = TypeAdapter(dict[str, JsonValue])


@pytest.fixture(name="instrumented")
def instrument_pydantic_ai(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn on the Pydantic AI instrumentation the entry point turns on."""
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()


@asynccontextmanager
async def reviewing(
    capfire: CaptureLogfire, review: ScriptedReview, *, instrument: bool = False
) -> AsyncGenerator[Rig]:
    async with rig(instrument=instrument, scripted=StartTaskModel(review=review)) as r:
        await wait_for_logs(capfire, ENDINGS_FOLLOWED, 3)
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        yield r


async def post_until_reviewed(r: Rig, review: ScriptedReview) -> str:
    """POST `TEXT` and return its Task id once its result is under review."""
    task_id = await post(r.served, TEXT)
    r.gate.set()
    async with asyncio.timeout(EVENT_TIMEOUT):
        _ = await review.entered.wait()
    return task_id


async def read(r: Rig, task_id: str) -> Snapshot:
    response = await r.served.http.get(f"/tasks/{task_id}")
    return Snapshot.model_validate_json(response.content)


def revision_id(capfire: CaptureLogfire) -> str:
    [started] = logs(capfire, STARTED)
    return str((started.attributes or {}).get("revision_id"))


@pytest.mark.usefixtures("instrumented")
async def test_a_requested_revision_gives_one_outcome(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    review = ScriptedReview(FEEDBACK, held=True)
    with instrumentation_undone(monkeypatch):
        async with (
            reviewing(capfire, review, instrument=True) as r,
            r.served.events(graceful=True) as stream,
        ):
            task_id = await post_until_reviewed(r, review)
            held = await read(r, task_id)
            r.model.result = RESULT_TWO
            review.release.set()
            event = await stream.next_event()
            fetched = await read(r, task_id)
            await wait_for_logs(capfire, EVENT_TASK, 2)
    unread = await stream.rest()

    completed = Snapshot(task_id=task_id, status="completed", result=RESULT_TWO)
    assert held == Snapshot(task_id=task_id, status="working")
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert Snapshot.model_validate_json(event["data"]) == completed
    assert fetched == completed
    assert unread == ""
    assert REVISED.validate_json(r.model.prompts[-1]) == {
        "description": TEXT,
        "original_result": {
            "summary": RESULT.summary,
            "keywords": [*RESULT.keywords],
        },
        "feedback": FEEDBACK,
    }
    [reviewed] = review.prompts
    assert PROMPT.validate_json(reviewed) == {"text": TEXT, "summary": RESULT.summary}
    assert_review_trace(capfire)
    assert error_records(capfire) == []


def assert_review_trace(capfire: CaptureLogfire) -> None:
    [wait] = logs(capfire, WAIT)
    [requested], [started], [outcome] = (
        logs(capfire, template) for template in (REQUESTED, STARTED, OUTCOME)
    )
    [reviewing_span] = logs(capfire, REVIEW)
    [agent] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == "invoke_agent reviewer"
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]
    for record in (requested, started, outcome, reviewing_span):
        assert descends_from(capfire, record, wait)
    assert descends_from(capfire, agent, reviewing_span)
    assert (
        (requested.start_time or 0)
        <= (started.start_time or 0)
        <= (outcome.start_time or 0)
    )


async def test_an_unanswered_revision_start_fails_the_text(
    capfire: CaptureLogfire,
) -> None:
    review = ScriptedReview(FEEDBACK, held=True)
    async with (
        reviewing(capfire, review) as r,
        r.served.events(graceful=True) as stream,
    ):
        task_id = await post_until_reviewed(r, review)
        await wait_for_logs(capfire, EVENT_TASK, 1)
        calls = r.held.seen["tools/call"]
        r.held.hold("tools/call", 1)
        review.release.set()
        event = await stream.next_event()
        fetched = await read(r, task_id)
        sent = r.held.seen["tools/call"] - calls
        r.held.release()
    unread = await stream.rest()

    frame = Snapshot.model_validate_json(event["data"])
    assert event["event"] == "task.failed"
    assert event["id"] == task_id
    assert frame.error is not None
    assert frame.error.startswith("revision failed: ")
    assert fetched == frame
    assert unread == ""
    assert sent == 1
    assert error_records(capfire) == []


async def test_a_delete_during_the_revision_stops_the_worker(
    capfire: CaptureLogfire,
) -> None:
    review = ScriptedReview(FEEDBACK, held=True)
    async with (
        reviewing(capfire, review) as r,
        r.served.events(graceful=True) as stream,
    ):
        task_id = await post_until_reviewed(r, review)
        r.gate.clear()
        review.release.set()
        await wait_for_logs(capfire, SKILL, 2)
        response = await r.served.http.delete(f"/tasks/{task_id}")
        event = await stream.next_event()
        await wait_for_logs(capfire, STOPPED, 1)
    unread = await stream.rest()

    [stopped] = logs(capfire, STOPPED)
    assert response.status_code == 204
    assert event["event"] == "task.cancelled"
    assert event["id"] == task_id
    assert unread == ""
    assert (stopped.attributes or {}).get("task_id") == revision_id(capfire)
    assert (stopped.attributes or {}).get("stage") == "running"
    assert error_records(capfire) == []
