"""Two event agents share the tasks of one MCP server: only the granted one runs.

The MCP server is real: Streamable HTTP on a loopback port. The event agents are
wired as the entry point wires them, with its expected outcomes installed.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import logfire
import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue
from pydantic_ai.models.function import FunctionModel
from starlette.types import ASGIApp

from mcp_harness.contract import CLAIM_WORK, Session
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent.tasks import CALL_TIMEOUT_SECONDS, Worker
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import descends_from, error_records, exception_types, finished, logs
from tests.support.client import WARN, wait_for_logs
from tests.support.hand_backs import HandBackRecorder
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    SERVER,
    HeldModel,
    RecordingModel,
    event_agent,
    wait_for_completed,
)
from tests.support.tasks import start_task
from tests.support.unreachable import Fault, ToolFault

pytestmark = [
    pytest.mark.asyncio,
]

SUBSCRIBED: Final = "subscribed to {event_type}"
CLAIMED: Final = "task claimed {task_id}"
REFUSED: Final = "task claim refused {task_id}"
SKIPPED: Final = "task skipped {task_id}"
EVENT_TASK: Final = "event agent task {task_id}"
SEND_CLAIM: Final = "MCP send tools/call claim_work"
INFO: Final = 9
CALL_SECONDS: Final = 0.2


@pytest.fixture(name="instrumented")
def instrument_pydantic_ai(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn on the Pydantic AI instrumentation the entry point turns on.

    Teardown restores the default every later agent starts with.
    """
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()


def attributes(span: ReadableSpan) -> dict[str, AttributeValue]:
    return dict(span.attributes or {})


def claimants(capfire: CaptureLogfire, template: str) -> list[AttributeValue]:
    return [attributes(span)["claimant"] for span in logs(capfire, template)]


@asynccontextmanager
async def serving(app: ASGIApp | None = None) -> AsyncGenerator[RestartableMcpServer]:
    """Serve an MCP server, with `app` in place of the default one, to the agents."""
    with (
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            if app is not None:
                await mcp.stop()
                await mcp.start(app)
            yield mcp


@pytest.mark.usefixtures("instrumented")
@pytest.mark.parametrize(
    "names",
    [["worker-agent-1", "worker-agent-2"], ["worker-agent-1", "worker-agent-1"]],
    ids=["two names", "one name twice"],
)
async def test_named_workers_claim_and_run_their_agents_under_their_names(
    capfire: CaptureLogfire, names: list[str]
) -> None:
    model = HeldModel(stage="selection")
    first, second = (
        Worker(FunctionModel(model), server=SERVER, name=name) for name in names
    )
    async with (
        serving() as mcp,
        event_agent(mcp, first),
        event_agent(mcp, second),
        Session.http(mcp.url) as client,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 4)
        task = await start_task(client, "First.")
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await model.entered.wait()
        await wait_for_logs(capfire, SKIPPED, 1)
        model.release.set()
        await wait_for_completed(capfire, task.task_id)
        await wait_for_logs(capfire, EVENT_TASK, 2)
    [granted] = [str(claimant) for claimant in claimants(capfire, CLAIMED)]
    [refused] = [str(claimant) for claimant in claimants(capfire, REFUSED)]
    [skipped] = logs(capfire, SKIPPED)
    assert model.runs["First."] == 1
    assert granted != refused
    winner, loser = sorted(names, key=granted.startswith, reverse=True)
    assert granted.startswith(f"{winner}-")
    assert refused.startswith(f"{loser}-")
    assert attributes(skipped)["claimant"] == refused
    assert {span.name for span in finished(capfire, "invoke_agent ")} == {
        f"invoke_agent {winner}"
    }


@pytest.mark.usefixtures("instrumented")
async def test_two_workers_run_the_model_once_per_task(
    capfire: CaptureLogfire,
) -> None:
    recorder = HandBackRecorder()
    instance = Instance.create()
    instance.add_middleware(recorder)
    model = HeldModel(stage="selection")
    async with (
        serving(instance.http_app(path="/mcp")) as mcp,
        event_agent(mcp, model.worker()),
        event_agent(mcp, model.worker()),
        Session.http(mcp.url) as client,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 4)
        task = await start_task(client, "First.")
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await model.entered.wait()
        await wait_for_logs(capfire, SKIPPED, 1)
        model.release.set()
        await wait_for_completed(capfire, task.task_id)
        await wait_for_logs(capfire, EVENT_TASK, 2)
    [granted] = claimants(capfire, CLAIMED)
    [refused] = claimants(capfire, REFUSED)
    [skipped] = logs(capfire, SKIPPED)
    [refusal] = logs(capfire, REFUSED)
    [run] = finished(capfire, "agent run {task_id}")
    [root_run] = [
        root
        for root in finished(capfire, EVENT_TASK)
        if descends_from(capfire, run, root)
    ]
    [root_skip] = [
        root for root in finished(capfire, EVENT_TASK) if root is not root_run
    ]
    assert model.selections["First."] == 1
    assert model.runs["First."] == 1
    assert recorder.for_task(task.task_id) == ["submit_result"]
    assert refused != granted
    assert attributes(refusal)["outcome"] == "taken"
    assert attributes(skipped)["outcome"] == "taken"
    assert attributes(skipped)["claimant"] == refused
    assert attributes(skipped)["logfire.level_num"] == INFO
    assert len(logs(capfire, "event received {event_type} {task_id}")) == 1
    assert len(finished(capfire, "invoke_agent worker-agent")) == 2
    assert descends_from(capfire, skipped, root_skip)
    assert not descends_from(capfire, skipped, root_run)
    assert error_records(capfire) == []


async def test_a_worker_that_missed_a_task_never_claims_it(
    capfire: CaptureLogfire,
) -> None:
    recorder = HandBackRecorder()
    instance = Instance.create()
    instance.add_middleware(recorder)
    held = HeldModel(stage="run")
    late = RecordingModel()
    async with (
        serving(instance.http_app(path="/mcp")) as mcp,
        event_agent(mcp, held.worker()),
        Session.http(mcp.url) as client,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        first = await start_task(client, "First.")
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await held.entered.wait()
        async with event_agent(mcp, late.worker()):
            await wait_for_logs(capfire, SUBSCRIBED, 4)
            second = await start_task(client, "Second.")
            await wait_for_completed(capfire, second.task_id)
            held.release.set()
            await wait_for_completed(capfire, first.task_id)
            await wait_for_logs(capfire, SKIPPED, 1)
            await wait_for_logs(capfire, EVENT_TASK, 3)
    [skipped] = logs(capfire, SKIPPED)
    held_claimant = attributes(skipped)["claimant"]
    by_task = {
        task: [
            attributes(span)
            for span in logs(capfire, CLAIMED)
            if attributes(span)["task_id"] == task
        ]
        for task in (first.task_id, second.task_id)
    }
    assert [claim["claimant"] for claim in by_task[first.task_id]] == [held_claimant]
    assert [claim["claimant"] for claim in by_task[second.task_id]] != [held_claimant]
    assert len(by_task[second.task_id]) == 1
    assert attributes(skipped)["task_id"] == second.task_id
    assert attributes(skipped)["outcome"] == "not_waiting"
    assert [attributes(span)["task_id"] for span in logs(capfire, REFUSED)] == [
        second.task_id
    ]
    assert recorder.for_task(first.task_id) == ["submit_result"]
    assert held.selections["First."] == 1
    assert held.runs["First."] == 1
    assert "First." not in late.prompts
    assert "First." not in late.selection_prompts
    assert late.prompts == ["Second."]
    assert error_records(capfire) == []


@pytest.mark.parametrize(
    ("fault", "call_seconds", "warned"),
    [(Fault.CUT, CALL_TIMEOUT_SECONDS, False), (Fault.STALL, CALL_SECONDS, True)],
    ids=["cut", "stalled"],
)
async def test_a_lost_claim_answer_is_claimed_again_on_a_new_session(
    capfire: CaptureLogfire,
    fault: Fault,
    call_seconds: float,
    *,
    warned: bool,
) -> None:
    """A cut answer closes the whole client, so an event stream may report the
    loss before the claim request has ended; a stalled one only the claim sees.
    """
    model = RecordingModel()
    worker = Worker(FunctionModel(model), server=SERVER, call_seconds=call_seconds)
    app = ToolFault(
        Instance.create().http_app(path="/mcp"), fault, frozenset({CLAIM_WORK})
    )
    async with (
        serving(app) as mcp,
        event_agent(mcp, worker),
        Session.http(mcp.url) as client,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        task = await start_task(client, "First.")
        await wait_for_completed(capfire, task.task_id)
        await wait_for_logs(capfire, EVENT_TASK, 1)
    sends = finished(capfire, SEND_CLAIM)
    [selecting] = finished(capfire, "skill selection {task_id}")
    [faulted] = [
        span
        for span in sends
        if span.events
        or span.status.status_code is not StatusCode.UNSET
        or attributes(span).get("logfire.level_num") == WARN
    ] or [sends[0]]
    assert len(sends) == 2
    [lost] = logs(capfire, "MCP connection lost")
    [reopened] = logs(capfire, "MCP connection reopened")
    first_claim = sends[0].start_time if fault is Fault.CUT else sends[0].end_time
    assert (first_claim or 0) <= (lost.start_time or 0)
    assert (sends[0].end_time or 0) <= (sends[1].start_time or 0)
    assert (lost.start_time or 0) <= (reopened.start_time or 0)
    assert (reopened.start_time or 0) <= (sends[1].start_time or 0)
    assert (sends[1].end_time or 0) <= (selecting.start_time or 0)
    if warned:
        assert attributes(faulted).get("logfire.level_num") == WARN
    else:
        assert attributes(faulted).get("logfire.level_num") != WARN
    assert faulted.status.status_code is StatusCode.UNSET
    assert exception_types(faulted) == []
    assert len(logs(capfire, CLAIMED)) == 1
    assert logs(capfire, SKIPPED) == []
    assert model.selection_prompts == ["First."]
    assert model.prompts == ["First."]
    assert error_records(capfire) == []
