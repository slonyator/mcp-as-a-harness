import asyncio
import time
from typing import Final, final

import httpx2
import logfire
import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport, FastMCPTransport
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.trace import SpanContext
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client import gateway
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.tasks import Agent, NoTaskCreatedError
from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    UnavailableError,
    process_task_arguments,
)
from mcp_harness.contract.connection import MCP_ERROR
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.e2e.stack import free_port
from tests.spans import exception_types, logs
from tests.support.client import (
    REPLY,
    StartTaskModel,
    logged_task_ids,
    tool_calls,
    tool_returns,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import serve_holding, session_on
from tests.support.tasks import TEXT, ending_tasks, start_task
from tests.support.unreachable import Rejecting, silent_app

LIST: Final = "tools/list"
WARNING_LEVEL: Final = 13
CALL: Final = "tools/call"
MARGIN: Final = 2.0
CREATED: Final = "task created {task_id}"
ALREADY: Final = "a task was already started"
NOT_A_TASK: Final = "did not run as a task"
DEADLINE: Final = 0.1
SLOW: Final = 3 * DEADLINE


@final
class Starts:
    """A start that runs process_task as an MCP Task and records each call."""

    def __init__(self) -> None:
        self.descriptions: list[str] = []
        self.links: list[SpanContext] = []

    async def __call__[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str, link: SpanContext
    ) -> str:
        self.descriptions.append(description)
        self.links.append(link)
        return (await start_task(client, description)).task_id


@final
class Scripted:
    """A model that answers with each scripted response in turn and records requests."""

    def __init__(self, *responses: ModelResponse) -> None:
        self.responses = list(responses)
        self.returns: list[list[str]] = []
        self.model = FunctionModel(self.respond)

    def respond(self, messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        self.returns.append(tool_returns(messages[-1]))
        return self.responses.pop(0)


@final
class RecordedClients:
    """Stands in for `Client`, building the real one and recording its timeouts."""

    def __init__(self) -> None:
        self.timeouts: list[tuple[float | None, float | None]] = []

    def __call__(
        self,
        source: FastMCP[None],
        *,
        init_timeout: float | None = None,
        timeout: float | None = None,
    ) -> Client[FastMCPTransport]:
        self.timeouts.append((init_timeout, timeout))
        return Client(source, init_timeout=init_timeout, timeout=timeout)


def reply() -> ModelResponse:
    return ModelResponse(parts=[TextPart(REPLY)])


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I started task 1234.")])


def unreachable_url() -> str:
    return f"http://127.0.0.1:{free_port()}/mcp"


def fails_with(error: Exception) -> FunctionModel:
    def raise_error(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        raise error

    return FunctionModel(raise_error)


def held_server() -> FastMCP[None]:
    return create_server(result_timeout_seconds=EVENT_TIMEOUT)


@final
class ServerStarts:
    """A start through the client service's own adapter, as a POST makes it."""

    def __init__(self, server: TaskServer) -> None:
        self.server = server

    async def __call__[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str, link: SpanContext
    ) -> str:
        _ = link
        return await self.server.start(client, description)


async def sleeping(_prompt: str) -> None:
    await asyncio.sleep(SLOW)


class TestCreate:
    @pytest.mark.asyncio
    async def test_starts_one_task_and_returns_its_id_and_the_reply(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel()
        starts = Starts()
        agent = Agent(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            with logfire.span("request"):
                link = trace.get_current_span().get_span_context()
                receipt = await agent.create(TEXT, starts)

        assert receipt.reply == REPLY
        assert logged_task_ids(capfire, CREATED) == [receipt.task_id]
        assert starts.descriptions == [TEXT]
        assert starts.links == [link]
        assert scripted.tool_names == [[PROCESS_TASK], [PROCESS_TASK]]
        assert scripted.returns == [[f"task {receipt.task_id} started"]]

    @pytest.mark.asyncio
    async def test_bounds_the_handshake_and_every_request_of_its_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        recorded = RecordedClients()
        monkeypatch.setattr("mcp_harness.client.tasks.Client", recorded)
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)
        server = held_server()
        agent = Agent(server, StartTaskModel().model)
        async with connect(server), ending_tasks(server, capfire):
            _ = await agent.create(TEXT, Starts())

        assert recorded.timeouts == [(DEADLINE, DEADLINE)]

    @pytest.mark.asyncio
    async def test_parallel_and_later_calls_start_nothing_more(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel(calls_per_response=(2, 1))
        agent = Agent(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            receipt = await agent.create(TEXT, Starts())

        task_id = receipt.task_id
        assert logged_task_ids(capfire, CREATED) == [task_id]
        assert sorted(scripted.returns[0]) == sorted(
            [f"task {task_id} started", ALREADY]
        )
        assert scripted.returns[1] == [f"{ALREADY}: {task_id}"]

    @pytest.mark.asyncio
    async def test_a_rejected_submission_does_not_use_up_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = Scripted(
            tool_calls(PROCESS_TASK, [process_task_arguments("")]),
            tool_calls(PROCESS_TASK, [process_task_arguments(TEXT)]),
            reply(),
        )
        agent = Agent(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            receipt = await agent.create(TEXT, Starts())

        [_, [rejected], started] = scripted.returns
        assert logged_task_ids(capfire, CREATED) == [receipt.task_id]
        assert NOT_A_TASK in rejected
        assert started == [f"task {receipt.task_id} started"]

    @pytest.mark.asyncio
    async def test_a_call_without_a_description_is_a_rejected_submission(
        self,
    ) -> None:
        server = held_server()
        scripted = Scripted(tool_calls(PROCESS_TASK, [{}]), reply())
        agent = Agent(server, scripted.model)
        async with connect(server):
            with pytest.raises(NoTaskCreatedError, match="did not start a task"):
                _ = await agent.create(TEXT, Starts())

        [_, [rejected]] = scripted.returns
        assert NOT_A_TASK in rejected

    @pytest.mark.asyncio
    async def test_a_run_whose_starts_are_all_rejected_is_no_task(self) -> None:
        server = held_server()
        scripted = Scripted(
            tool_calls(PROCESS_TASK, [process_task_arguments("")]),
            tool_calls(PROCESS_TASK, [process_task_arguments("")]),
            reply(),
        )
        agent = Agent(server, scripted.model)
        async with connect(server):
            with pytest.raises(NoTaskCreatedError, match="did not start a task"):
                _ = await agent.create(TEXT, Starts())

    @pytest.mark.asyncio
    async def test_raises_when_the_model_starts_no_task(self) -> None:
        server = held_server()
        agent = Agent(server, FunctionModel(only_talks))

        async with connect(server):
            with pytest.raises(NoTaskCreatedError, match="did not start a task"):
                _ = await agent.create(TEXT, Starts())

    @pytest.mark.asyncio
    async def test_concurrent_submissions_each_start_their_own_task(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        both_prompted = asyncio.Barrier(2)

        async def rendezvous(_prompt: str) -> None:
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await both_prompted.wait()

        starts = Starts()
        agent = Agent(server, StartTaskModel(rendezvous).model)
        async with connect(server), ending_tasks(server, capfire):
            first, second = await asyncio.gather(
                agent.create("First text.", starts),
                agent.create("Second text.", starts),
            )

        assert first.task_id != second.task_id
        assert sorted(starts.descriptions) == ["First text.", "Second text."]

    @pytest.mark.asyncio
    async def test_an_agent_built_from_a_url_sees_only_process_task(self) -> None:
        """Both ends share this process, so Logfire warns about its own context."""
        scripted = StartTaskModel()
        async with RestartableMcpServer() as mcp:
            agent = Agent(mcp.url, scripted.model)
            receipt = await agent.create(TEXT, Starts())

        assert scripted.tool_names == [[PROCESS_TASK], [PROCESS_TASK]]
        assert scripted.returns == [[f"task {receipt.task_id} started"]]

    @pytest.mark.asyncio
    async def test_raises_unavailable_with_the_connect_error_as_cause(
        self,
    ) -> None:
        agent = Agent(unreachable_url(), StartTaskModel().model)
        with pytest.raises(UnavailableError) as raised:
            _ = await agent.create(TEXT, Starts())
        assert raised.value.__cause__ is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(RuntimeError("broken"), id="runtime"),
            pytest.param(ValueError("bad"), id="value"),
            pytest.param(PROTOCOL_ERROR(-32000, "gone"), id="protocol"),
            pytest.param(
                httpx2.ReadTimeout("slow"),
                id="not-a-connect-error",
            ),
            pytest.param(httpx2.ConnectError("refused"), id="connect-error"),
        ],
    )
    async def test_does_not_map_a_failure_of_the_model_run(
        self, error: Exception
    ) -> None:
        agent = Agent(create_server(), fails_with(error))
        with pytest.raises(type(error)) as raised:
            _ = await agent.create(TEXT, Starts())
        assert raised.value is error

    @pytest.mark.asyncio
    async def test_a_model_that_fails_after_the_start_still_returns_the_task(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        model = StartTaskModel(reply_error=RuntimeError("model down")).model
        async with connect(server), ending_tasks(server, capfire):
            receipt = await Agent(server, model).create(TEXT, Starts())

        assert receipt.reply is None
        [warning] = logs(capfire, "reply failed {task_id}")
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == receipt.task_id
        assert warning.attributes["reason"] == "model down"
        assert warning.attributes["logfire.level_num"] == WARNING_LEVEL
        assert exception_types(warning) == []

    @pytest.mark.asyncio
    async def test_a_handshake_that_never_answers_is_unavailable_at_the_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)
        scripted = StartTaskModel()
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(silent_app())
            started = time.monotonic()
            with pytest.raises(UnavailableError):
                _ = await Agent(mcp.url, scripted.model).create(TEXT, Starts())
            elapsed = time.monotonic() - started

        assert DEADLINE <= elapsed < MARGIN
        assert scripted.prompts == []

    @pytest.mark.asyncio
    async def test_a_stalled_discovery_is_unavailable_before_the_model_runs(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)
        scripted = StartTaskModel()
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            held.hold(LIST)
            started = time.monotonic()
            with pytest.raises(UnavailableError):
                _ = await Agent(mcp.url, scripted.model).create(TEXT, Starts())
            elapsed = time.monotonic() - started

        assert DEADLINE <= elapsed < MARGIN
        assert scripted.prompts == []
        assert not [
            span
            for span in capfire.exporter.exported_spans
            if "invoke_agent" in span.name
        ]

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_discovery_is_no_task(self) -> None:
        scripted = StartTaskModel()
        server = held_server()
        server.add_middleware(Rejecting(LIST))
        async with connect(server):
            with pytest.raises(NoTaskCreatedError) as raised:
                _ = await Agent(server, scripted.model).create(TEXT, Starts())

        assert isinstance(raised.value.__cause__, MCP_ERROR)
        assert scripted.prompts == []

    @pytest.mark.asyncio
    async def test_an_unanswered_submission_is_unavailable_at_the_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            held.hold(CALL)
            async with session_on(mcp) as session:
                started = time.monotonic()
                with pytest.raises(UnavailableError):
                    _ = await Agent(mcp.url, StartTaskModel().model).create(
                        TEXT, ServerStarts(TaskServer(session))
                    )
                elapsed = time.monotonic() - started

        assert DEADLINE <= elapsed < MARGIN
        assert held.seen[CALL] == 1

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_submission_is_no_task(self) -> None:
        server = held_server()
        server.add_middleware(Rejecting(CALL))
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp) as session:
                with pytest.raises(NoTaskCreatedError) as raised:
                    _ = await Agent(mcp.url, StartTaskModel().model).create(
                        TEXT, ServerStarts(TaskServer(session))
                    )

        assert isinstance(raised.value.__cause__, MCP_ERROR)

    @pytest.mark.asyncio
    async def test_a_model_slower_than_the_deadline_still_starts_its_task(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", DEADLINE)
        server = held_server()
        async with connect(server), ending_tasks(server, capfire):
            receipt = await Agent(server, StartTaskModel(sleeping).model).create(
                TEXT, Starts()
            )

        assert receipt.reply == REPLY
        assert logged_task_ids(capfire, CREATED) == [receipt.task_id]
