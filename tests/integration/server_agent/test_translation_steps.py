"""Two event agents carry one translation: one translates, the other proofreads."""

import asyncio
from typing import Final

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.contract import PROOFREADING, Session, Translation, WorkerRole
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
from tests.support.client import wait_for_logs
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    HeldModel,
    RecordingModel,
    event_agent,
    fields_of,
)
from tests.support.tasks import (
    DRAFT,
    LANGUAGE,
    TEXT,
    ended,
    hand_back,
    outcome_of,
    start_translation,
    wait_created,
)

pytestmark = [
    pytest.mark.asyncio,
]

SUBSCRIBED: Final = "subscribed to {event_type}"
CLAIMED: Final = "task claimed {task_id}"
SELECTION: Final = "skill selection {task_id}"
EVENT_TASK: Final = "event agent task {task_id}"
SOURCE: Final = {"language": LANGUAGE, "text": TEXT}
FLOW: Final = (
    "task created {task_id}",
    CLAIMED,
    "event received {event_type} {task_id}",
    "skill loaded {skill_uri} for {task_id}",
    "agent run {task_id}",
    "task completed {task_id}",
)


def flow_of(capfire: CaptureLogfire, task_id: str) -> list[str]:
    """The templates the one piece of work left, in the order they started."""
    records = sorted(
        (record.start_time or 0, template)
        for template in (*FLOW, SELECTION)
        for record in logs(capfire, template)
        if (record.attributes or {}).get("task_id") == task_id
    )
    return [template for _, template in records]


def claimant_of(capfire: CaptureLogfire, task_id: str) -> str:
    [claimed] = [
        record
        for record in logs(capfire, CLAIMED)
        if (record.attributes or {}).get("task_id") == task_id
    ]
    return str((claimed.attributes or {}).get("claimant"))


async def test_a_translation_is_proofread_by_another_worker_before_it_returns(
    capfire: CaptureLogfire,
) -> None:
    results = [
        Translation(translation="Von einem."),
        Translation(translation="Vom anderen."),
    ]
    models = [RecordingModel(result) for result in results]
    with tolerate_unclosed_push_stream():
        async with (
            RestartableMcpServer() as mcp,
            event_agent(mcp, models[0].worker()),
            event_agent(mcp, models[1].worker()),
            Session.http(mcp.url) as client,
        ):
            await wait_for_logs(capfire, SUBSCRIBED, 4)
            task = await start_translation(client)
            outcome = outcome_of(await ended(task))
            await wait_for_logs(capfire, EVENT_TASK, 4)
    second_id = f"{task.task_id}:{PROOFREADING}"
    [translator] = [
        model
        for model in models
        if [fields_of(each) for each in model.prompts] == [SOURCE]
    ]
    [proofreader] = [model for model in models if model is not translator]
    draft = results[models.index(translator)].translation
    assert [fields_of(each) for each in proofreader.prompts] == [
        {**SOURCE, "draft": draft}
    ]
    assert outcome.structured_content == proofreader.result
    assert [model.offered for model in models] == [[], []]
    assert flow_of(capfire, task.task_id) == list(FLOW)
    assert flow_of(capfire, second_id) == list(FLOW)
    assert claimant_of(capfire, task.task_id) != claimant_of(capfire, second_id)
    assert error_records(capfire) == []


async def test_cancelling_the_translation_stops_proofreading(
    capfire: CaptureLogfire,
) -> None:
    model = HeldModel()
    with tolerate_unclosed_push_stream():
        async with (
            RestartableMcpServer() as mcp,
            Session.http(mcp.url, WorkerRole(), timeout=EVENT_TIMEOUT) as translator,
        ):
            task = await start_translation(translator)
            await wait_created(capfire, task.task_id)
            async with event_agent(mcp, model.worker()):
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                accepted = await hand_back(
                    translator, task.task_id, DRAFT, claimant="translator"
                )
                assert not accepted.is_error
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await model.entered.wait()
                await task.cancel()
                async with asyncio.timeout(EVENT_TIMEOUT / 2):
                    await wait_for_logs(capfire, "task stopped {task_id}", 1)
                assert (await ended(task)).status == "cancelled"

    [stopped] = logs(capfire, "task stopped {task_id}")
    second = f"{task.task_id}:{PROOFREADING}"
    assert (stopped.attributes or {}).get("task_id") == second
    assert (stopped.attributes or {}).get("stage") == "running"
    assert flow_of(capfire, second) == list(FLOW)[:-1]
    assert logs(capfire, "hand-back refused {task_id}") == []
    assert error_records(capfire) == []
