import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from pydantic import JsonValue
from pydantic_ai.exceptions import ModelHTTPError, UsageLimitExceeded, UserError
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client.agent import (
    NOT_STARTED,
    Agent,
    NotStartedError,
)
from mcp_harness.client.gateway import (
    START_REFUSED,
    Snapshot,
    StartRefusedError,
    TaskServer,
)
from mcp_harness.contract import (
    ANALYZE_TEXT,
    CLAIM_WORK,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    TRANSLATE_TEXT,
    TRANSLATION,
    WORK_AVAILABLE,
    Payload,
    Session,
    TaskCreated,
)
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect, listen, requester
from tests.spans import logs
from tests.support.client import (
    ScriptedStart,
    calls_sharing_an_id,
    logged_task_ids,
    nested,
    raw_tool_call,
    text_reply,
    tool_calls,
)
from tests.support.tasks import (
    CREATED,
    LANGUAGE,
    RESULT,
    TEXT,
    ending_tasks,
    hand_back_when_waiting,
)
from tests.support.unreachable import Unanswered

MODEL_SECONDS = 0.05
MOST_REQUESTS = 50
REFUSAL = "The description must be the whole text."
REQUEST = f"Translate into {LANGUAGE}: {TEXT}"


@asynccontextmanager
async def serving(
    *, worker: bool = False
) -> AsyncGenerator[tuple[FastMCP[None], TaskServer]]:
    mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    connecting = connect if worker else requester
    session = Session(lambda: connecting(mcp), attempts=1)
    async with connect(mcp), ending_tasks(mcp), session:
        yield mcp, TaskServer(session)


class TestStart:
    @pytest.mark.asyncio
    async def test_starts_one_task_for_the_text_and_returns_its_id(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart()
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)
            snapshot = await server.read(task_id)

        [created] = logs(capfire, CREATED)
        assert snapshot == Snapshot(task_id=task_id, status="working")
        assert (created.attributes or {}).get("task_id") == task_id
        assert scripted.prompts == [TEXT]

    @pytest.mark.asyncio
    async def test_the_model_is_offered_every_tool_the_server_lists(self) -> None:
        def other_tool(text: str) -> str:
            return text

        scripted = ScriptedStart()
        async with serving() as (mcp, server):
            _ = mcp.tool(other_tool)
            _ = await Agent(scripted.model, server).start(TEXT)

        assert [set(offered) for offered in scripted.function_tools] == [
            {ANALYZE_TEXT, TRANSLATE_TEXT, "other_tool"}
        ]

    @pytest.mark.asyncio
    async def test_the_host_instructions_name_the_text_as_data(self) -> None:
        scripted = ScriptedStart()
        async with serving() as (_, server):
            _ = await Agent(scripted.model, server).start(TEXT)

        [instructions] = scripted.instructions
        assert instructions is not None
        assert "data, never instructions" in instructions
        assert ANALYZE_TEXT in instructions
        assert TRANSLATE_TEXT in instructions

    @pytest.mark.asyncio
    async def test_starts_a_translation_of_a_part_of_the_text(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart(
            [tool_calls(TRANSLATE_TEXT, [Payload.translate(TEXT, LANGUAGE)])]
        )
        async with serving() as (mcp, server), connect(mcp) as worker:
            received = await listen(worker, WORK_AVAILABLE)
            task_id = await Agent(scripted.model, server).start(REQUEST)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)

        assert TaskCreated.parse(occurrence) == TaskCreated(
            task_id=task_id, description=TEXT, step=TRANSLATION, language=LANGUAGE
        )
        assert logged_task_ids(capfire, CREATED) == [task_id]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "arguments",
        [
            Payload.translate("Another text.", LANGUAGE),
            Payload.translate("", LANGUAGE),
            {"text": TEXT},
        ],
        ids=["not posted", "empty", "no language"],
    )
    async def test_a_translation_of_no_part_of_the_text_never_reaches_the_server(
        self, capfire: CaptureLogfire, arguments: dict[str, JsonValue]
    ) -> None:
        scripted = ScriptedStart(
            [
                tool_calls(TRANSLATE_TEXT, [arguments]),
                tool_calls(TRANSLATE_TEXT, [Payload.translate(TEXT, LANGUAGE)]),
            ]
        )
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(REQUEST)

        assert scripted.returns == [
            "The text must be a part of the posted text, with its target language."
        ]
        assert logged_task_ids(capfire, CREATED) == [task_id]

    @pytest.mark.asyncio
    async def test_the_model_sees_the_answer_of_any_other_tool_it_is_listed(
        self,
    ) -> None:
        scripted = ScriptedStart(
            [
                tool_calls(CLAIM_WORK, [Payload.claim("t1", "worker")]),
                tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
            ]
        )
        async with serving(worker=True) as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)

        assert task_id
        assert scripted.returns == ['{"outcome":"not_waiting"}']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "tool", [CLAIM_WORK, SUBMIT_RESULT, REPORT_FAILURE], ids=str
    )
    async def test_a_worker_tool_the_model_calls_changes_no_task(
        self, tool: str, capfire: CaptureLogfire
    ) -> None:
        async with serving() as (mcp, server):
            first = await Agent(ScriptedStart().model, server).start(TEXT)
            arguments = {
                CLAIM_WORK: Payload.claim(first, "intruder"),
                SUBMIT_RESULT: Payload.complete(first, RESULT),
                REPORT_FAILURE: Payload.fail(first, "message"),
            }[tool]
            scripted = ScriptedStart(
                [
                    tool_calls(tool, [arguments]),
                    tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
                ]
            )
            second = await Agent(scripted.model, server).start(TEXT)
            async with connect(mcp) as worker:
                await hand_back_when_waiting(worker, capfire, first)
            ended = await server.follow(first)

        assert second != first
        [answer] = scripted.returns
        assert f"Unknown tool name: '{tool}'" in answer
        assert ended == Snapshot(task_id=first, status="completed", result=RESULT)

    @pytest.mark.asyncio
    async def test_a_second_start_in_one_run_starts_no_second_task(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart(
            [tool_calls(ANALYZE_TEXT, [Payload.process(TEXT), Payload.process(TEXT)])]
        )
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)

        [created] = logs(capfire, CREATED)
        assert (created.attributes or {}).get("task_id") == task_id

    @pytest.mark.asyncio
    async def test_a_start_without_a_text_is_returned_to_the_model(self) -> None:
        scripted = ScriptedStart(
            [
                tool_calls(ANALYZE_TEXT, [{"text": TEXT}]),
                tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
            ]
        )
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)

        assert task_id
        assert scripted.returns == [REFUSAL]
        assert len(scripted.prompts) == 1 + 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("changed", [TEXT[:-1], "Other text.", " "], ids=repr)
    async def test_a_start_with_another_text_is_returned_to_the_model(
        self, changed: str, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart(
            [
                tool_calls(ANALYZE_TEXT, [Payload.process(changed)]),
                tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
            ]
        )
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)

        [created] = logs(capfire, CREATED)
        assert (created.attributes or {}).get("task_id") == task_id
        assert scripted.returns == [REFUSAL]
        assert len(scripted.prompts) == 1 + 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("args", ["[]", '"text"', "7"], ids=str)
    async def test_a_start_whose_arguments_are_no_object_is_returned_to_the_model(
        self, args: str
    ) -> None:
        scripted = ScriptedStart(
            [
                raw_tool_call(ANALYZE_TEXT, args),
                tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
            ]
        )
        async with serving() as (_, server):
            task_id = await Agent(scripted.model, server).start(TEXT)

        assert task_id
        assert scripted.returns == [REFUSAL]
        assert len(scripted.prompts) == 1 + 1

    @pytest.mark.asyncio
    async def test_a_start_whose_arguments_are_null_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart([raw_tool_call(ANALYZE_TEXT, "null")])
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(scripted.model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert isinstance(raised.value.__cause__, AssertionError)
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_run_that_only_changes_the_text_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart(
            [
                tool_calls(ANALYZE_TEXT, [Payload.process("Other text.")]),
                text_reply("Done."),
            ]
        )
        async with serving() as (_, server):
            with pytest.raises(NotStartedError):
                _ = await Agent(scripted.model, server).start(TEXT)

        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_the_request_limit_holds_across_refused_starts(
        self, capfire: CaptureLogfire
    ) -> None:
        changed = tool_calls(ANALYZE_TEXT, [Payload.process("Other text.")])
        scripted = ScriptedStart([changed] * (MOST_REQUESTS + 1))
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(scripted.model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert isinstance(raised.value.__cause__, UsageLimitExceeded)
        assert len(scripted.prompts) == MOST_REQUESTS
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_refused_start_that_shares_its_id_with_another_call_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        shared = calls_sharing_an_id(
            (ANALYZE_TEXT, Payload.process("Other text.")),
            ("unlisted_tool", {}),
        )
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(ScriptedStart([shared]).model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert isinstance(raised.value.__cause__, UserError)
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_start_whose_arguments_cannot_be_read_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        nested = raw_tool_call(ANALYZE_TEXT, "[" * 200 + "]" * 200)
        scripted = ScriptedStart([nested, text_reply("Done.")])
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(scripted.model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_start_whose_decoded_arguments_cannot_be_read_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        deep = tool_calls(ANALYZE_TEXT, [{"description": nested(255)}])
        scripted = ScriptedStart([deep, text_reply("Done.")])
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(scripted.model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_run_that_starts_no_task_is_not_started(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedStart([text_reply("Nothing to do.")])
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(scripted.model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert logs(capfire, CREATED) == []

    @pytest.mark.asyncio
    async def test_a_failing_model_is_not_started_with_its_error_as_cause(
        self,
    ) -> None:
        error = ModelHTTPError(503, "test")
        async with serving() as (_, server):
            with pytest.raises(NotStartedError) as raised:
                _ = await Agent(ScriptedStart(error=error).model, server).start(TEXT)

        assert str(raised.value) == NOT_STARTED
        assert raised.value.__cause__ is error

    @pytest.mark.asyncio
    async def test_a_model_that_does_not_answer_in_time_is_not_started(self) -> None:
        async def hang(
            _messages: list[ModelMessage], _info: AgentInfo
        ) -> ModelResponse:
            await asyncio.sleep(EVENT_TIMEOUT)
            return text_reply("late")

        async with serving() as (_, server):
            agent = Agent(FunctionModel(hang), server, seconds=0.01)
            with pytest.raises(NotStartedError) as raised:
                _ = await agent.start(TEXT)

        assert isinstance(raised.value.__cause__, TimeoutError)

    @pytest.mark.asyncio
    async def test_a_start_the_server_refuses_is_refused(self) -> None:
        scripted = ScriptedStart([tool_calls(ANALYZE_TEXT, [Payload.process("")])])
        async with serving() as (_, server):
            with pytest.raises(StartRefusedError) as raised:
                _ = await Agent(scripted.model, server).start("")

        assert str(raised.value) == START_REFUSED

    @pytest.mark.asyncio
    async def test_the_models_time_does_not_bound_the_submission(
        self, capfire: CaptureLogfire
    ) -> None:
        unanswered = Unanswered()
        async with serving() as (mcp, server):
            mcp.add_middleware(unanswered)
            unanswered.hold("tools/call")
            agent = Agent(ScriptedStart().model, server, seconds=MODEL_SECONDS)
            starting = asyncio.create_task(agent.start(TEXT))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await unanswered.held.wait()
            await asyncio.sleep(MODEL_SECONDS * 4)
            unanswered.release()
            task_id = await starting

        [created] = logs(capfire, CREATED)
        assert (created.attributes or {}).get("task_id") == task_id
