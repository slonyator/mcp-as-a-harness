import asyncio
import secrets
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing, asynccontextmanager, suppress
from typing import Final, cast, final, override

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventOccurrence
from fastmcp_tasks import TasksExtension
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, REQUEST_TIMEOUT
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from pydantic import JsonValue

from mcp_harness.client import gateway
from mcp_harness.client.gateway import (
    UNREACHABLE,
    NotFoundError,
    Snapshot,
    TaskServer,
)
from mcp_harness.contract import (
    PROTOCOL_ERROR,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    Session,
    Subscription,
    TaskCompleted,
    UnavailableError,
    connection,
)
from mcp_harness.contract.connection import ERROR_RESPONSE_MESSAGE, MCP_ERROR, Feed
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.spans import error_records, exception_types, finished, logs
from tests.support.client import INFO, WARN, FastPolls, logged_task_ids, wait_for_logs
from tests.support.endings import Endings
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import STALL_TIMEOUT, session_on
from tests.support.streams import Relayed, Tracked, relaying
from tests.support.tasks import (
    RESULT,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    start_task,
    wait_created,
)
from tests.support.unreachable import Rejecting, error_responses

FOLLOWED: Final = "task endings followed {event_type}"
UNHEARD: Final = "task endings unheard {event_type}"
UNREADABLE: Final = "task ending unreadable {event_type}"
SETTLE: Final = 0.3
SAFETY_SECONDS: Final = 3.0
SEND_GET: Final = "MCP send tasks/get"
ENDINGS_SPAN: Final = "task endings {event_type}"
ENDING_TYPES: Final = (TASK_COMPLETED, TASK_FAILED, TASK_CANCELLED)
READ_PAUSE: Final = 0.01
CALL: Final = "tools/call"


def docket_failing_server() -> FastMCP[None]:
    """A server whose process_task fails in Docket instead of handing back."""
    server: FastMCP[None] = FastMCP("docket-failing")
    suffix = secrets.token_hex(16)
    server.add_extension(TasksExtension(url=f"memory://{suffix}", name=suffix))

    async def process_task(description: str) -> str:
        raise MCPError(INTERNAL_ERROR, f"docket level failure for {description}")

    _ = server.tool(process_task, task=TaskConfig(mode="required"))
    return server


async def settled(server: TaskServer, task_id: str) -> Snapshot:
    """Read the Task until it leaves `working`."""
    for _ in range(int(EVENT_TIMEOUT / READ_PAUSE)):
        snapshot = await server.read(task_id)
        if snapshot.status != "working":
            return snapshot
        await asyncio.sleep(READ_PAUSE)
    msg = f"task {task_id} never left working"
    raise AssertionError(msg)


def ignore_loss(_error: Exception) -> None:
    return None


def ignore_wake(_event_type: str) -> None:
    return None


@final
class Unreadable[TransportT: FastMCPTransport](Tracked[TransportT]):
    """A real subscription that yields each occurrence blanked, then as it came."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        async with aclosing(super().__aiter__()) as occurrences:
            async for occurrence in occurrences:
                yield occurrence.model_copy(update=BLANKED)
                yield occurrence


BLANKED: Final[dict[str, JsonValue]] = {"data": {}}


def attribute(record: ReadableSpan, name: str) -> str:
    return str((record.attributes or {}).get(name))


def unreadable_first(
    client: InMemoryClient, event_type: str, *, cursor: str | None
) -> Unreadable[FastMCPTransport]:
    return Unreadable(client, event_type, cursor=cursor)


@final
class HoldRead(Middleware):
    """Hold the next `tasks/get` once armed, until `release` is set."""

    def __init__(self) -> None:
        self.armed = False
        self.held = asyncio.Event()
        self.release = asyncio.Event()

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if self.armed and context.method == "tasks/get":
            self.armed = False
            self.held.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await self.release.wait()
        return await call_next(context)


async def end_one_task_of_each_type(
    client: InMemoryClient,
    capfire: CaptureLogfire,
    relays: list[Relayed[FastMCPTransport]],
) -> list[str]:
    """Complete one Task, fail one and cancel one; return their ids."""
    done = (await start_task(client, TEXT)).task_id
    failed = (await start_task(client, TEXT)).task_id
    cancelled = (await start_task(client, TEXT)).task_id
    await hand_back_when_waiting(client, capfire, done)
    await hand_back_failure_when_waiting(client, capfire, failed, "failed")
    await wait_created(capfire, cancelled)
    await cancel_task(client, cancelled)
    for relay, task_id in zip(relays, (done, failed, cancelled), strict=True):
        await relay.delivered(f"{task_id}:ended")
    return [done, failed, cancelled]


async def reopened(relays: list[Relayed[FastMCPTransport]], count: int) -> None:
    """Wait until `count` feeds have been opened."""
    for _ in range(int(EVENT_TIMEOUT / READ_PAUSE)):
        if len(relays) >= count:
            return
        await asyncio.sleep(READ_PAUSE)
    msg = f"fewer than {count} feeds were opened"
    raise AssertionError(msg)


@final
class Reachable:
    """A connect factory whose server can be made unreachable for new connections."""

    def __init__(self, mcp: FastMCP[None]) -> None:
        self._mcp = mcp
        self._reachable = True
        self.clients: list[InMemoryClient] = []

    def refuse(self) -> None:
        self._reachable = False

    def restore(self) -> None:
        self._reachable = True

    async def cut(self) -> None:
        close = cast("Callable[[], Awaitable[None]]", self.clients[-1].close)
        await close()

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[InMemoryClient]:
        if not self._reachable:
            msg = "Client failed to connect: refused"
            raise RuntimeError(msg)
        async with connect(self._mcp) as client:
            self.clients.append(client)
            yield client


@final
class StubbornTimer:
    """A pause that survives cancellation until `release` or its safety deadline."""

    def __init__(self, safety_seconds: float) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self._safety_seconds = safety_seconds

    async def __call__(self, seconds: float) -> None:
        self.entered.set()
        while not self.release.is_set():
            try:
                await asyncio.sleep(seconds)
            except asyncio.CancelledError:
                with suppress(TimeoutError):
                    async with asyncio.timeout(self._safety_seconds):
                        _ = await self.release.wait()
                return


def task_reads(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("mcp.method.name") == "tasks/get"
    ]


class TestStart:
    @pytest.mark.asyncio
    async def test_starts_process_task_and_returns_its_id(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            task_id = await TaskServer(session).start(client, TEXT)
            await wait_for_logs(capfire, "task created {task_id}", 1)
            await cancel_task(client, task_id)

        assert logged_task_ids(capfire, "task created {task_id}") == [task_id]

    @pytest.mark.asyncio
    async def test_a_submission_nobody_answers_is_unavailable_and_sent_once(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            held.hold(CALL)
            async with (
                session_on(mcp) as session,
                Session.http(mcp.url, timeout=STALL_TIMEOUT) as client,
            ):
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        cause = raised.value.__cause__
        assert isinstance(cause, MCP_ERROR)
        assert cause.code == REQUEST_TIMEOUT
        assert held.seen[CALL] == 1

    @pytest.mark.asyncio
    async def test_an_error_response_to_the_submission_is_unavailable(self) -> None:
        app = Instance.create(result_timeout_seconds=STALL_TIMEOUT).http_app(
            path="/mcp"
        )
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(error_responses(app, CALL, count=1))
            async with session_on(mcp) as session, Session.http(mcp.url) as client:
                with pytest.raises(UnavailableError) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        assert isinstance(raised.value.__cause__, PROTOCOL_ERROR)
        assert str(raised.value.__cause__) == ERROR_RESPONSE_MESSAGE

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_submission_passes_unchanged(
        self,
    ) -> None:
        server = Instance.create(result_timeout_seconds=STALL_TIMEOUT)
        server.add_middleware(Rejecting(CALL))
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp) as session, Session.http(mcp.url) as client:
                with pytest.raises(MCP_ERROR) as raised:
                    _ = await TaskServer(session).start(client, TEXT)

        assert raised.value.code == INVALID_PARAMS

    @pytest.mark.asyncio
    async def test_a_rejected_submission_is_still_a_tool_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            with pytest.raises(ToolError):
                _ = await TaskServer(session).start(client, "")


class TestRead:
    @pytest.mark.asyncio
    async def test_reads_a_task_still_waiting_as_working(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            snapshot = await server.read(task_id)

        assert snapshot == Snapshot(task_id=task_id, status="working")

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_result_as_completed(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await hand_back_when_waiting(client, capfire, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_reads_a_handed_back_failure_as_failed_with_its_message(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await hand_back_failure_when_waiting(client, capfire, task_id, "x")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="failed", error="x")

    @pytest.mark.asyncio
    async def test_reads_a_docket_failure_as_failed_with_its_message(self) -> None:
        mcp = docket_failing_server()
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, "this")
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(
            task_id=task_id, status="failed", error="docket level failure for this"
        )

    @pytest.mark.asyncio
    async def test_reads_a_cancelled_task_as_cancelled(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await cancel_task(client, task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                _ = await TaskServer(session).read("nope")

        assert task_reads(capfire) == []

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads()
        mcp.add_middleware(rejecting)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                _ = await server.read(task_id)


GET: Final = "tasks/get"
TIMED_OUT: Final = "Request 'tasks/get' timed out"


class TestFollow:
    @pytest.mark.asyncio
    async def test_follows_a_task_to_its_end_pausing_the_servers_poll_interval(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            losses: list[Exception] = []
            server = TaskServer(session, sleep=polls)
            task_id = await server.start(client, TEXT)
            following = asyncio.create_task(
                server.follow(task_id, lost=losses.append, woken=ignore_wake)
            )
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await polls.polled.wait()
            await hand_back_when_waiting(client, capfire, task_id)
            snapshot = await following

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert polls.seconds
        assert set(polls.seconds) == {5.0}

    @pytest.mark.asyncio
    async def test_a_wake_ends_the_pause(self, capfire: CaptureLogfire) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                woken: list[str] = []
                async with server.listening():
                    polls.arm()
                    task_id = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(
                            task_id, lost=lambda _error: None, woken=woken.append
                        )
                    )
                    await polls.entered()
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await following
                polls.release()

        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert woken == ["task.completed"]
        assert logged_task_ids(capfire, "task woken {task_id}") == []

    @pytest.mark.asyncio
    async def test_a_pause_that_fails_ends_the_wait_with_its_error(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)

        exited = asyncio.Event()

        async def broken_pause(seconds: float) -> None:
            try:
                msg = f"the {seconds} second pause failed"
                raise RuntimeError(msg)
            finally:
                exited.set()

        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session, sleep=broken_pause)
            task_id = await server.start(client, TEXT)
            with pytest.raises(RuntimeError, match="pause failed") as failure:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await server.follow(
                        task_id, lost=ignore_loss, woken=ignore_wake
                    )

        assert failure.type is RuntimeError
        assert exited.is_set()

    @pytest.mark.asyncio
    async def test_a_cancel_while_a_woken_pause_cleans_up_is_not_swallowed(
        self, capfire: CaptureLogfire
    ) -> None:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        exited = asyncio.Event()

        async def slow_to_cancel(seconds: float) -> None:
            try:
                entered.set()
                await asyncio.sleep(seconds)
            except asyncio.CancelledError:
                cleaning.set()
                await asyncio.sleep(SETTLE)
                raise
            finally:
                exited.set()

        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=slow_to_cancel)
                async with server.listening():
                    task_id = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(task_id, lost=ignore_loss, woken=ignore_wake)
                    )
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await entered.wait()
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await cleaning.wait()
                    _ = following.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        async with asyncio.timeout(EVENT_TIMEOUT):
                            _ = await following
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await exited.wait()

        assert following.cancelled()

    @pytest.mark.asyncio
    async def test_a_pause_that_will_not_cancel_ends_the_wait_at_the_cleanup_bound(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", SETTLE)
        stubborn = StubbornTimer(SAFETY_SECONDS)

        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        waited = 0.0
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=stubborn)
                try:
                    async with server.listening():
                        task_id = await server.start(client, TEXT)
                        following = asyncio.create_task(
                            server.follow(task_id, lost=ignore_loss, woken=ignore_wake)
                        )
                        async with asyncio.timeout(EVENT_TIMEOUT):
                            _ = await stubborn.entered.wait()
                        await hand_back_when_waiting(client, capfire, task_id)
                        started = time.monotonic()
                        with pytest.raises(TimeoutError):
                            async with asyncio.timeout(EVENT_TIMEOUT):
                                _ = await following
                        waited = time.monotonic() - started
                finally:
                    stubborn.release.set()

        assert waited < EVENT_TIMEOUT / 2

    @pytest.mark.asyncio
    async def test_a_stubborn_timer_ends_at_its_safety_deadline_with_the_gate_closed(
        self,
    ) -> None:
        stubborn = StubbornTimer(SETTLE)
        pausing = asyncio.create_task(stubborn(EVENT_TIMEOUT))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await stubborn.entered.wait()
        _ = pausing.cancel()
        try:
            async with asyncio.timeout(SETTLE * 10):
                await pausing
        finally:
            stubborn.release.set()
            await pausing
        assert pausing.done()

    @pytest.mark.asyncio
    async def test_an_ending_before_the_wait_is_dropped(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        endings = Endings()
        endings.patch(monkeypatch)
        relays: list[Relayed[FastMCPTransport]] = relaying(monkeypatch, TASK_COMPLETED)
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        woken: list[str] = []
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                async with server.listening():
                    await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))
                    polls.arm()
                    task_id = await server.start(client, TEXT)
                    forged = await endings.forge(task_id, TaskCompleted)
                    await relays[0].delivered(forged)
                    following = asyncio.create_task(
                        server.follow(task_id, lost=ignore_loss, woken=woken.append)
                    )
                    await polls.entered()
                    await asyncio.sleep(SETTLE)
                    reads_before = len(finished(capfire, SEND_GET))
                    woken_before = list(woken)
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await following
                    polls.release()

        assert woken_before == []
        assert reads_before == 1
        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert woken == ["task.completed"]

    @pytest.mark.asyncio
    async def test_a_wake_during_a_read_ends_the_next_pause(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        endings = Endings()
        endings.patch(monkeypatch)
        relays: list[Relayed[FastMCPTransport]] = relaying(monkeypatch, TASK_COMPLETED)
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        holding = HoldRead()
        mcp.add_middleware(holding)
        woken: list[str] = []
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                async with server.listening():
                    await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))
                    polls.arm()
                    task_id = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(task_id, lost=ignore_loss, woken=woken.append)
                    )
                    await polls.entered()
                    holding.armed = True
                    polls.release()
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await holding.held.wait()
                    polls.arm()
                    forged = await endings.forge(task_id, TaskCompleted)
                    await relays[0].delivered(forged)
                    holding.release.set()
                    await polls.entered()
                    for _ in range(int(EVENT_TIMEOUT / READ_PAUSE)):
                        if woken:
                            break
                        await asyncio.sleep(READ_PAUSE)
                    woken_during_the_read = list(woken)
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await following
                    polls.release()

        assert woken_during_the_read == ["task.completed"]
        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_raises_a_servers_own_error_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        losses: list[Exception] = []
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads()
        mcp.add_middleware(rejecting)
        async with (
            Session(lambda: connect(mcp), attempts=3) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                _ = await server.follow(task_id, lost=losses.append, woken=ignore_wake)

        assert losses == []


class TestListening:
    @pytest.mark.asyncio
    async def test_follows_each_ending_type_in_a_span_that_ends_without_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        with tolerate_unclosed_push_stream():
            async with Session(lambda: connect(mcp), attempts=1) as session:
                with logfire.span("listener"):
                    link = trace.get_current_span().get_span_context()
                    server = TaskServer(session)
                    async with server.listening():
                        await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))

        spans = logs(capfire, ENDINGS_SPAN)
        assert {attribute(log, "event_type") for log in logs(capfire, FOLLOWED)} == set(
            ENDING_TYPES
        )
        assert {
            attribute(log, "logfire.level_num") for log in logs(capfire, FOLLOWED)
        } == {str(INFO)}
        assert {attribute(span, "event_type") for span in spans} == set(ENDING_TYPES)
        assert all(span.parent is None for span in spans)
        assert all(
            [linked.context for linked in span.links] == [link] for span in spans
        )
        assert all(span.status.status_code is StatusCode.UNSET for span in spans)
        assert [exception_types(span) for span in spans] == [[]] * len(spans)
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_a_refused_feed_leaves_the_task_to_polling(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads("events/poll")
        mcp.add_middleware(rejecting)
        rejecting.armed = True
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                async with server.listening():
                    await wait_for_logs(capfire, UNHEARD, len(ENDING_TYPES))
                    polls.arm()
                    task_id = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(task_id, lost=ignore_loss, woken=ignore_wake)
                    )
                    await polls.entered()
                    await hand_back_when_waiting(client, capfire, task_id)
                    polls.release()
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await following

        unheard = logs(capfire, UNHEARD)
        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert {attribute(log, "event_type") for log in unheard} == set(ENDING_TYPES)
        assert len(unheard) == len(ENDING_TYPES)
        assert all(attribute(log, "reason") for log in unheard)
        assert {attribute(log, "logfire.level_num") for log in unheard} == {str(WARN)}
        assert logs(capfire, FOLLOWED) == []
        assert {
            attribute(span, "mcp.method.name") for span in error_records(capfire)
        } == {"events/poll"}

    @pytest.mark.asyncio
    async def test_an_unreadable_ending_is_skipped(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        monkeypatch.setattr(Subscription, "open", unreadable_first)
        woken: list[str] = []
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                async with server.listening():
                    await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))
                    polls.arm()
                    task_id = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(task_id, lost=ignore_loss, woken=woken.append)
                    )
                    await polls.entered()
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        snapshot = await following
                    polls.release()

        unreadable = logs(capfire, UNREADABLE)
        assert snapshot == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert woken == ["task.completed"]
        assert [attribute(log, "event_type") for log in unreadable] == [TASK_COMPLETED]
        assert [attribute(log, "logfire.level_num") for log in unreadable] == [
            str(WARN)
        ]
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_an_exhausted_feed_follows_again_from_its_cursor(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        monkeypatch.setattr(gateway, "RETRY_INTERVAL_SECONDS", 0.05)
        relays: list[Relayed[FastMCPTransport]] = relaying(monkeypatch, *ENDING_TYPES)
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        reachable = Reachable(mcp)
        with tolerate_unclosed_push_stream():
            async with (
                Session(reachable.connect, attempts=1) as session,
                connect(mcp) as client,
            ):
                server = TaskServer(session, sleep=polls)
                async with server.listening():
                    await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))
                    first = list(relays)
                    ended = await end_one_task_of_each_type(client, capfire, relays)
                    advanced = {relay.name: relay.cursor for relay in first}
                    polls.arm()
                    lost_task = await server.start(client, TEXT)
                    following = asyncio.create_task(
                        server.follow(lost_task, lost=ignore_loss, woken=ignore_wake)
                    )
                    await polls.entered()
                    reachable.refuse()
                    cutting = asyncio.create_task(reachable.cut())
                    polls.release()
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        unreachable = await following
                    await cutting
                    await wait_for_logs(capfire, UNHEARD, len(ENDING_TYPES))
                    reachable.restore()
                    await reopened(relays, len(ENDING_TYPES) * 2)
                    reopened_from = {
                        relay.name: relay.opened_from for relay in relays[-3:]
                    }

        assert unreachable == Snapshot(
            task_id=lost_task, status="failed", error=UNREACHABLE
        )
        assert len(ended) == len(ENDING_TYPES)
        assert reopened_from == advanced
        assert all(advanced[name] for name in ENDING_TYPES)
        assert len(logs(capfire, FOLLOWED)) == len(ENDING_TYPES)

    @pytest.mark.asyncio
    async def test_an_unexpected_reader_failure_is_raised_when_listening_ends(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        failed = asyncio.Event()
        count: list[str] = []

        async def broken_follow(
            _session: Session[FastMCPTransport], event_type: str
        ) -> Feed[FastMCPTransport]:
            count.append(event_type)
            if len(count) == len(ENDING_TYPES):
                failed.set()
            msg = f"the {event_type} feed broke"
            raise RuntimeError(msg)

        monkeypatch.setattr(Session, "follow", broken_follow)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            server = TaskServer(session)

            async def listen_until_broken() -> None:
                async with server.listening():
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await failed.wait()

            with pytest.raises(RuntimeError, match="feed broke") as failure:
                await listen_until_broken()

        assert failure.type is RuntimeError
        assert sorted(count) == sorted(ENDING_TYPES)

    @pytest.mark.asyncio
    async def test_a_feed_that_could_not_open_opens_later(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0.05)
        monkeypatch.setattr(gateway, "RETRY_INTERVAL_SECONDS", 0.05)
        reachable = Reachable(mcp)
        with tolerate_unclosed_push_stream():
            async with Session(reachable.connect, attempts=1) as session:
                reachable.refuse()
                await reachable.cut()
                server = TaskServer(session)
                async with server.listening():
                    await wait_for_logs(capfire, UNHEARD, len(ENDING_TYPES))
                    followed_before = logs(capfire, FOLLOWED)
                    reachable.restore()
                    await wait_for_logs(capfire, FOLLOWED, len(ENDING_TYPES))

        assert followed_before == []
        assert {attribute(log, "event_type") for log in logs(capfire, FOLLOWED)} == set(
            ENDING_TYPES
        )


class TestCancel:
    @pytest.mark.asyncio
    async def test_cancels_a_running_task(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            await server.cancel(task_id)
            snapshot = await settled(server, task_id)

        assert snapshot == Snapshot(task_id=task_id, status="cancelled")

    @pytest.mark.asyncio
    async def test_a_task_never_started_here_is_not_found_without_asking(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create()
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(NotFoundError, match="task nope not found"):
                await TaskServer(session).cancel("nope")

        assert [
            span.name
            for span in capfire.exporter.exported_spans
            if (span.attributes or {}).get("mcp.method.name") == "tasks/cancel"
        ] == []

    @pytest.mark.asyncio
    async def test_another_invalid_params_error_is_raised_as_itself(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(rejecting := RejectTaskReads("tasks/cancel"))
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            server = TaskServer(session)
            task_id = await server.start(client, TEXT)
            rejecting.armed = True
            with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                await server.cancel(task_id)
            rejecting.armed = False
