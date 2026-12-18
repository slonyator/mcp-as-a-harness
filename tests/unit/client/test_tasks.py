from typing import Final, final

import httpx2
import logfire
import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.trace import SpanContext
from pydantic import JsonValue
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.tasks import Launcher, NoTaskCreatedError
from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    Payload,
)
from mcp_harness.contract.connection import MCP_ERROR
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect
from tests.spans import exception_types, logs
from tests.support.client import (
    REPLY,
    StartTaskModel,
    logged_task_ids,
    tool_calls,
    tool_returns,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import session_on
from tests.support.tasks import TEXT, ending_tasks, start_task
from tests.support.unreachable import Refusing, Rejecting

LIST: Final = "tools/list"
WARNING_LEVEL: Final = 13
CALL: Final = "tools/call"
CREATED: Final = "task created {task_id}"
ALREADY: Final = "a task was already started"
NOT_A_TASK: Final = "did not run as a task"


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


def reply() -> ModelResponse:
    return ModelResponse(parts=[TextPart(REPLY)])


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I started task 1234.")])


def fails_with(error: Exception) -> FunctionModel:
    def raise_error(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        raise error

    return FunctionModel(raise_error)


def held_server() -> FastMCP[None]:
    return Instance.create(result_timeout_seconds=EVENT_TIMEOUT)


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


class TestCreate:
    @pytest.mark.asyncio
    async def test_starts_one_task_and_returns_its_id_and_the_reply(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel()
        starts = Starts()
        launcher = Launcher(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            with logfire.span("request"):
                link = trace.get_current_span().get_span_context()
                receipt = await launcher.create(TEXT, starts)

        assert receipt.reply == REPLY
        assert logged_task_ids(capfire, CREATED) == [receipt.task_id]
        assert starts.descriptions == [TEXT]
        assert starts.links == [link]
        assert scripted.tool_names == [[PROCESS_TASK], [PROCESS_TASK]]
        assert scripted.returns == [[f"task {receipt.task_id} started"]]

    @pytest.mark.asyncio
    async def test_parallel_and_later_calls_start_nothing_more(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel(calls_per_response=(2, 1))
        launcher = Launcher(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            receipt = await launcher.create(TEXT, Starts())

        task_id = receipt.task_id
        assert logged_task_ids(capfire, CREATED) == [task_id]
        assert sorted(scripted.returns[0]) == sorted(
            [f"task {task_id} started", ALREADY]
        )
        assert scripted.returns[1] == [f"{ALREADY}: {task_id}"]

    @pytest.mark.asyncio
    async def test_the_model_is_offered_no_argument(self) -> None:
        schemas: list[dict[str, JsonValue]] = []

        def record(_messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            schemas.extend(tool.parameters_json_schema for tool in info.function_tools)
            return reply()

        server = held_server()
        async with connect(server):
            with pytest.raises(NoTaskCreatedError):
                _ = await Launcher(server, FunctionModel(record)).create(TEXT, Starts())

        assert schemas == [{"type": "object", "properties": {}}]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param(Payload.process("Some."), id="shortened"),
            pytest.param(Payload.process(""), id="empty"),
        ],
    )
    async def test_the_submitted_text_is_started_whatever_the_model_sends(
        self, capfire: CaptureLogfire, arguments: dict[str, JsonValue]
    ) -> None:
        server = held_server()
        scripted = Scripted(tool_calls(PROCESS_TASK, [arguments]), reply())
        starts = Starts()
        async with connect(server), ending_tasks(server, capfire):
            _ = await Launcher(server, scripted.model).create(TEXT, starts)

        assert starts.descriptions == [TEXT]

    @pytest.mark.asyncio
    async def test_a_rejected_submission_does_not_use_up_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        server.add_middleware(Refusing(times=1))
        scripted = Scripted(
            tool_calls(PROCESS_TASK, [{}]),
            tool_calls(PROCESS_TASK, [{}]),
            reply(),
        )
        launcher = Launcher(server, scripted.model)
        async with connect(server), ending_tasks(server, capfire):
            receipt = await launcher.create(TEXT, Starts())

        [_, [rejected], started] = scripted.returns
        assert logged_task_ids(capfire, CREATED) == [receipt.task_id]
        assert NOT_A_TASK in rejected
        assert started == [f"task {receipt.task_id} started"]

    @pytest.mark.asyncio
    async def test_a_run_whose_starts_are_all_rejected_is_no_task(self) -> None:
        server = held_server()
        server.add_middleware(Refusing())
        scripted = Scripted(
            tool_calls(PROCESS_TASK, [{}]),
            tool_calls(PROCESS_TASK, [{}]),
            reply(),
        )
        launcher = Launcher(server, scripted.model)
        async with connect(server):
            with pytest.raises(NoTaskCreatedError, match="did not start a task"):
                _ = await launcher.create(TEXT, Starts())

    @pytest.mark.asyncio
    async def test_raises_when_the_model_starts_no_task(self) -> None:
        server = held_server()
        launcher = Launcher(server, FunctionModel(only_talks))

        async with connect(server):
            with pytest.raises(NoTaskCreatedError, match="did not start a task"):
                _ = await launcher.create(TEXT, Starts())

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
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
        launcher = Launcher(Instance.create(), fails_with(error))
        with pytest.raises(type(error)) as raised:
            _ = await launcher.create(TEXT, Starts())
        assert raised.value is error

    @pytest.mark.asyncio
    async def test_a_model_that_fails_after_the_start_still_returns_the_task(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        model = StartTaskModel(reply_error=RuntimeError("model down")).model
        async with connect(server), ending_tasks(server, capfire):
            receipt = await Launcher(server, model).create(TEXT, Starts())

        assert receipt.reply is None
        [warning] = logs(capfire, "reply failed {task_id}")
        assert warning.attributes is not None
        assert warning.attributes["task_id"] == receipt.task_id
        assert warning.attributes["reason"] == "model down"
        assert warning.attributes["logfire.level_num"] == WARNING_LEVEL
        assert exception_types(warning) == []

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_discovery_is_no_task(self) -> None:
        scripted = StartTaskModel()
        server = held_server()
        server.add_middleware(Rejecting(LIST))
        async with connect(server):
            with pytest.raises(NoTaskCreatedError) as raised:
                _ = await Launcher(server, scripted.model).create(TEXT, Starts())

        assert isinstance(raised.value.__cause__, MCP_ERROR)
        assert scripted.prompts == []

    @pytest.mark.asyncio
    async def test_a_protocol_error_answer_to_the_submission_is_no_task(self) -> None:
        server = held_server()
        server.add_middleware(Rejecting(CALL))
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with session_on(mcp) as session:
                with pytest.raises(NoTaskCreatedError) as raised:
                    _ = await Launcher(mcp.url, StartTaskModel().model).create(
                        TEXT, ServerStarts(TaskServer(session))
                    )

        assert isinstance(raised.value.__cause__, MCP_ERROR)
