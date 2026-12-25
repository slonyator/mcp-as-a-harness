"""A posted request for a translation returns once two workers took their steps."""

from functools import partial
from typing import Final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import (
    PROOFREADING,
    TRANSLATE_TEXT,
    Payload,
    Session,
    Translation,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
from tests.support.asgi import serving
from tests.support.client import (
    FastPolls,
    ScriptedStart,
    http_health,
    logged_task_ids,
    tool_calls,
    wait_for_logs,
)
from tests.support.following import post, serving_server
from tests.support.server_agent import RecordingModel, event_agent, fields_of
from tests.support.tasks import LANGUAGE

pytestmark = pytest.mark.asyncio

SENTENCE: Final = "MCP lets agents share tools, events and skills."
REQUEST: Final = f"Translate into {LANGUAGE}: {SENTENCE}"
STEP_LOGS: Final = (
    "task created {task_id}",
    "task claimed {task_id}",
    "agent run {task_id}",
    "task completed {task_id}",
)


async def test_a_posted_translation_is_streamed_once_both_workers_are_done(
    capfire: CaptureLogfire,
) -> None:
    results = [
        Translation(translation="Von einem."),
        Translation(translation="Vom anderen."),
    ]
    models = [RecordingModel(result) for result in results]
    start = ScriptedStart(
        [tool_calls(TRANSLATE_TEXT, [Payload.translate(SENTENCE, LANGUAGE)])]
    )
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    with tolerate_unclosed_push_stream():
        async with serving_server(server.http_app(path="/mcp")) as mcp:
            app = App(
                partial(Session.http, mcp.url, EventsClientExtension()),
                http_health(mcp.url),
                start.model,
                attempts=1,
                sleep=FastPolls(),
            ).build()
            async with (
                event_agent(mcp, models[0].worker()),
                event_agent(mcp, models[1].worker()),
                serving(app) as served,
                served.events(graceful=True) as stream,
            ):
                await wait_for_logs(capfire, "subscribed to {event_type}", 4)
                task_id = await post(served, REQUEST)
                event = await stream.next_event()
                await wait_for_logs(capfire, "event agent task {task_id}", 4)
    second_id = f"{task_id}:{PROOFREADING}"
    assert sorted(len(model.prompts) for model in models) == [1, 1]
    [proofreader] = [
        model for model in models if "draft" in fields_of(model.prompts[0])
    ]
    assert (event["event"], event["id"]) == ("task.completed", task_id)
    assert Snapshot.model_validate_json(event["data"]) == Snapshot(
        task_id=task_id, status="completed", result=proofreader.result
    )
    for template in STEP_LOGS:
        assert logged_task_ids(capfire, template) == [task_id, second_id]
    claimants = {
        str((log.attributes or {}).get("claimant"))
        for log in logs(capfire, "task claimed {task_id}")
    }
    assert len(claimants) == len(models)
    assert logged_task_ids(capfire, "task result {task_id}") == [task_id]
    assert error_records(capfire) == []
