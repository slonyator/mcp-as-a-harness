"""The event agent hands every outcome back, and an expected one is no error.

The MCP server is real: Streamable HTTP on a loopback port. The event agent is
wired as its entry point wires it, with its expected outcomes installed.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial
from typing import Final, override

import logfire
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from logfire.testing import CaptureLogfire
from mcp_types import CallToolRequestParams
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import BaseModel, JsonValue
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness import telemetry
from mcp_harness.contract import CLAIM_TASK, Session, TaskResult, connection
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.tasks import Worker
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import (
    descends_from,
    error_records,
    exception_types,
    finished,
    is_error,
    logs,
)
from tests.support.client import WARN, wait_for_logs
from tests.support.hand_backs import faulty_app
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    RESULT,
    SERVER,
    RecordingModel,
    connect_agent,
    created_occurrences,
    event_agent,
    selection,
    started,
    stop_on_first_prompt,
    wait_for_completed,
    wait_for_pending,
)
from tests.support.tasks import (
    claim,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    start_task,
    text_of,
)
from tests.support.unreachable import Fault

pytestmark = [
    pytest.mark.asyncio,
]

HAND_BACK_SECONDS: Final = 0.2
RETRY_SECONDS: Final = 0.05
INTRUDER: Final = "intruder"
GRANTED: Final[dict[str, JsonValue]] = {"outcome": "granted"}
EARLIER: Final = TaskResult(summary="Done earlier.", keywords=["x", "y", "z"])
RUN_SPANS: Final = ("agent run {task_id}", "invoke_agent agent", "chat function:")
COMPLETE: Final = "tools/call complete_task"
SEND_COMPLETE: Final = "MCP send tools/call complete_task"


def run_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """The one span of each `RUN_SPANS` name that belongs to the processing run."""
    [run] = finished(capfire, "agent run {task_id}")
    spans: list[ReadableSpan] = []
    for name in RUN_SPANS:
        [span] = [
            span
            for span in finished(capfire, name)
            if span is run or descends_from(capfire, span, run)
        ]
        spans.append(span)
    return spans


class UncaughtError(LookupError):
    """A failure of a type the event agent does not catch."""


@pytest.fixture(name="instrumented")
def instrument_pydantic_ai(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn on the Pydantic AI instrumentation the entry point turns on.

    Teardown restores the default every later agent starts with.
    """
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()


def client_spans(capfire: CaptureLogfire, name: str) -> list[ReadableSpan]:
    return [
        span
        for span in finished(capfire, name)
        if span.name == name and span.kind is SpanKind.CLIENT
    ]


def hand_back_records(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if str((span.attributes or {}).get("logfire.msg_template")).startswith(
            "hand-back"
        )
    ]


def code(span: ReadableSpan) -> str | None:
    value = (span.attributes or {}).get("rpc.response.status_code")
    return None if value is None else str(value)


def failed_hand_back(capfire: CaptureLogfire, name: str) -> ReadableSpan:
    """The one hand-back call called `name` that did not answer normally."""
    [span] = [
        span
        for span in client_spans(capfire, name)
        if span.events
        or span.status.status_code is not StatusCode.UNSET
        or (span.attributes or {}).get("logfire.level_num") == WARN
    ]
    return span


def assert_warning(span: ReadableSpan) -> None:
    assert (span.attributes or {}).get("logfire.level_num") == WARN
    assert span.status.status_code is StatusCode.UNSET
    assert exception_types(span) == []


def error_names(capfire: CaptureLogfire) -> list[str]:
    return [span.name for span in error_records(capfire)]


@asynccontextmanager
async def serving(
    capfire: CaptureLogfire, worker: Worker, fault: Fault | None = None
) -> AsyncGenerator[RestartableMcpServer]:
    """Serve an MCP server, with `fault` on its first hand-back, to the worker."""
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            if fault is not None:
                await mcp.stop()
                await mcp.start(faulty_app(fault))
            async with event_agent(mcp, worker):
                await wait_for_logs(capfire, "subscribed to {event_type}", 2)
                yield mcp


@pytest.mark.usefixtures("instrumented")
@pytest.mark.parametrize(
    ("error", "text"),
    [
        (RuntimeError("model unavailable"), "model unavailable"),
        (RuntimeError(), "RuntimeError"),
    ],
    ids=["message", "empty"],
)
async def test_a_failed_run_is_handed_back_and_exports_one_error(
    capfire: CaptureLogfire, error: RuntimeError, text: str
) -> None:
    model = RecordingModel(fail_on="Will fail.", error=error)
    async with (
        serving(capfire, model.worker()) as mcp,
        Session.http(mcp.url) as client,
    ):
        task = await start_task(client, "Will fail.")
        outcome = outcome_of(await ended(task))
        await wait_for_logs(capfire, "event agent task {task_id}", 1)
    [root] = logs(capfire, "event agent task {task_id}")
    [hand_back] = client_spans(capfire, "tools/call fail_task")
    assert root.parent is None
    assert (root.attributes or {}).get("task_id") == task.task_id
    assert descends_from(capfire, hand_back, root)
    assert outcome.is_error
    assert outcome.text == text
    [failed] = error_records(capfire)
    assert (failed.attributes or {}).get("logfire.msg_template") == (
        "task failed {task_id}"
    )
    assert exception_types(failed) == ["RuntimeError"]
    [run] = logs(capfire, "agent run {task_id}")
    assert descends_from(capfire, run, root)
    assert descends_from(capfire, failed, root)
    assert hand_back_records(capfire) == []
    for span in run_spans(capfire):
        assert_warning(span)


@pytest.mark.usefixtures("instrumented")
async def test_a_run_that_fails_with_an_uncaught_type_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel(fail_on="Will fail.", error=UncaughtError("unexpected"))
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        mcp = Instance.create()
        async with (
            connect_agent(mcp) as client,
            Session(partial(connect_agent, mcp), attempts=1) as session,
        ):
            [(occurrence, _)] = await created_occurrences(client, ["Will fail."])
            with pytest.raises(UncaughtError):
                await model.worker().process(session, occurrence)
    for span in run_spans(capfire):
        assert is_error(span)


@pytest.mark.usefixtures("instrumented")
async def test_a_failed_selection_is_one_error_and_the_next_task_succeeds(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    failures = [RuntimeError("model unavailable")]

    async def answer(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if selection(info, model.skill) is not None and failures:
            raise failures.pop()
        return model(messages, info)

    async with (
        serving(capfire, Worker(FunctionModel(answer), server=SERVER)) as mcp,
        Session.http(mcp.url) as client,
    ):
        task = await start_task(client, "First.")
        outcome = outcome_of(await ended(task))
        second = await started(mcp, "Second.")
        await wait_for_completed(capfire, second)
    assert outcome.is_error
    assert outcome.text == "model unavailable"
    assert model.prompts == ["Second."]
    [failed] = error_records(capfire)
    [root] = [
        span
        for span in finished(capfire, "event agent task {task_id}")
        if descends_from(capfire, failed, span)
    ]
    assert [
        span
        for span in finished(capfire, "skills/get")
        if span.kind is SpanKind.CLIENT and descends_from(capfire, span, root)
    ] == []
    assert (failed.attributes or {}).get("logfire.msg_template") == (
        "task failed {task_id}"
    )
    assert (failed.attributes or {}).get("task_id") == task.task_id
    [selecting] = [
        span
        for span in finished(capfire, "skill selection {task_id}")
        if (span.attributes or {}).get("task_id") == task.task_id
    ]
    [agent_span] = [
        span
        for span in finished(capfire, "invoke_agent skill_selector")
        if descends_from(capfire, span, selecting)
    ]
    [chat] = [
        span
        for span in finished(capfire, "chat function:")
        if descends_from(capfire, span, agent_span)
    ]
    for span in (selecting, agent_span, chat):
        assert_warning(span)


async def test_an_unreachable_server_is_a_warning_and_the_agent_continues(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", RETRY_SECONDS)
    model = RecordingModel()
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            worker = Worker(
                FunctionModel(stop_on_first_prompt(mcp, model, stop=True)),
                server=SERVER,
            )
            async with event_agent(mcp, worker):
                await wait_for_logs(capfire, "subscribed to {event_type}", 2)
                first = await started(mcp, "First.")
                await wait_for_logs(capfire, "hand-back failed {task_id}", 1)
                await mcp.start()
                await wait_for_pending(
                    capfire, "MCP send events/stream task.created", 2
                )
                second = await started(mcp, "Second.")
                await wait_for_completed(capfire, second)
    [failed] = logs(capfire, "hand-back failed {task_id}")
    assert_warning(failed)
    assert (failed.attributes or {}).get("task_id") == first
    assert model.prompts.count("First.") == 1
    assert logs(capfire, "task failed {task_id}") == []
    span = failed_hand_back(capfire, COMPLETE)
    assert code(span) == "-32000"
    assert_warning(span)
    assert error_names(capfire) == []


@pytest.mark.parametrize(
    ("fault", "call_seconds", "status_code", "warned"),
    [
        (Fault.CUT, None, "-32000", (COMPLETE,)),
        (Fault.STALL, HAND_BACK_SECONDS, "-32001", (COMPLETE, SEND_COMPLETE)),
    ],
    ids=["dropped", "timed-out"],
)
async def test_a_lost_hand_back_is_a_warning_and_the_task_keeps_its_result(
    capfire: CaptureLogfire,
    fault: Fault,
    call_seconds: float | None,
    status_code: str,
    warned: tuple[str, ...],
) -> None:
    model = RecordingModel()
    worker = (
        model.worker()
        if call_seconds is None
        else Worker(FunctionModel(model), server=SERVER, call_seconds=call_seconds)
    )
    async with (
        serving(capfire, worker, fault) as mcp,
        Session.http(mcp.url) as client,
    ):
        task = await start_task(client, "First.")
        outcome = outcome_of(await ended(task))
        await wait_for_logs(capfire, "hand-back failed {task_id}", 1)
        second = await started(mcp, "Second.")
        await wait_for_completed(capfire, second)
    assert not outcome.is_error
    assert outcome.structured_content == RESULT
    assert model.prompts.count("First.") == 1
    assert logs(capfire, "task failed {task_id}") == []
    [failed] = logs(capfire, "hand-back failed {task_id}")
    assert_warning(failed)
    assert (failed.attributes or {}).get("task_id") == task.task_id
    span = failed_hand_back(capfire, COMPLETE)
    assert code(span) == status_code
    for name in warned:
        assert_warning(failed_hand_back(capfire, name))
    assert error_names(capfire) == []


class GrantUnlessIntruder(Middleware):
    """Answer every claim_task as granted, unless the claimant is the intruder."""

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == CLAIM_TASK:
            raw = context.message.model_dump_json(include={"arguments"})
            if _Claiming.model_validate_json(raw).arguments.claimant != INTRUDER:
                return ToolResult(structured_content=GRANTED)
        return await call_next(context)


class _Claimant(BaseModel):
    claimant: str


class _Claiming(BaseModel):
    arguments: _Claimant


REJECTIONS: Final = {False: "not waiting", True: "claimed by another worker"}


async def take_over(
    capfire: CaptureLogfire,
    client: Client[StreamableHttpTransport],
    task_id: str,
    gate: asyncio.Event,
    *,
    foreign: bool,
) -> str:
    """Hand the task back ahead of the worker, as its claimant or as an intruder.

    Returns the claim outcome of the intruder, or `granted` when the worker's own
    claimant handed back.
    """
    if not foreign:
        [claimed] = logs(capfire, "task claimed {task_id}")
        claimant = str((claimed.attributes or {})["claimant"])
        _ = await hand_back(client, task_id, EARLIER, claimant=claimant)
        gate.set()
        await wait_for_logs(capfire, "hand-back rejected {task_id}", 1)
        return "granted"
    outcome = await claim(client, task_id, INTRUDER)
    gate.set()
    await wait_for_logs(capfire, "hand-back rejected {task_id}", 1)
    _ = await hand_back(client, task_id, EARLIER, claimant=INTRUDER)
    return outcome


@pytest.mark.parametrize(
    "foreign", [False, True], ids=["not-waiting", "claimed-by-another"]
)
async def test_a_rejected_hand_back_is_a_warning(
    capfire: CaptureLogfire, *, foreign: bool
) -> None:
    gate = asyncio.Event()
    model = RecordingModel()

    async def held(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if selection(info, model.skill) is None:
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await gate.wait()
        return model(messages, info)

    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            if foreign:
                app = Instance.create()
                app.add_middleware(GrantUnlessIntruder())
                await mcp.stop()
                await mcp.start(app.http_app(path="/mcp"))
            async with (
                event_agent(mcp, Worker(FunctionModel(held), server=SERVER)),
                Session.http(mcp.url) as client,
            ):
                await wait_for_logs(capfire, "subscribed to {event_type}", 2)
                task = await start_task(client)
                await wait_for_logs(
                    capfire, "skill loaded {skill_uri} for {task_id}", 1
                )
                accepted = await take_over(
                    capfire, client, task.task_id, gate, foreign=foreign
                )
                outcome = outcome_of(await ended(task))
                await wait_for_logs(capfire, "event agent task {task_id}", 1)
    reason = f"task {task.task_id} is " + REJECTIONS[foreign]
    assert accepted == "granted"
    assert outcome.structured_content == EARLIER
    [rejected] = logs(capfire, "hand-back rejected {task_id}")
    assert (rejected.attributes or {}).get("logfire.level_num") == WARN
    assert (rejected.attributes or {}).get("task_id") == task.task_id
    assert (rejected.attributes or {}).get("reason") == reason
    assert_warning(failed_hand_back(capfire, COMPLETE))
    assert error_names(capfire) == []


async def test_another_tool_error_on_a_hand_back_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    async with (
        serving(capfire, RecordingModel().worker()) as mcp,
        Session.http(mcp.url) as client,
    ):
        refused = await hand_back_failure(client, "no-such-task", "")
    assert refused.is_error
    assert "not waiting" not in text_of(refused)
    [span] = client_spans(capfire, "tools/call fail_task")
    assert is_error(span)


async def test_a_server_error_response_on_a_hand_back_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    async with (
        serving(capfire, model.worker(), Fault.FAIL) as mcp,
        Session.http(mcp.url) as client,
    ):
        task = await start_task(client, "First.")
        await wait_for_logs(capfire, "hand-back failed {task_id}", 1)
        second = await started(mcp, "Second.")
        await wait_for_completed(capfire, second)
    [failed] = logs(capfire, "hand-back failed {task_id}")
    assert_warning(failed)
    assert (failed.attributes or {}).get("task_id") == task.task_id
    assert model.prompts.count("First.") == 1
    assert logs(capfire, "task failed {task_id}") == []
    for name in (COMPLETE, SEND_COMPLETE):
        span = failed_hand_back(capfire, name)
        assert code(span) == "-32603"
        assert is_error(span)


@pytest.mark.parametrize("closed", ["-32000", "-32001"])
async def test_a_hand_back_code_with_an_unrelated_exception_stays_an_error(
    capfire: CaptureLogfire, closed: str
) -> None:
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        pytest.raises(ValueError, match="unrelated"),
    ):
        fail_hand_back(closed)
    [ended_span] = finished(capfire, COMPLETE)
    assert is_error(ended_span)
    assert exception_types(ended_span) == ["ValueError"]


def fail_hand_back(closed: str) -> None:
    """End a hand-back span with a hand-back code but an unrelated exception."""
    with trace.get_tracer("test").start_as_current_span(COMPLETE) as span:
        span.set_attribute("rpc.response.status_code", closed)
        msg = "unrelated"
        raise ValueError(msg)
