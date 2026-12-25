import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire
from pydantic import BaseModel, JsonValue, TypeAdapter

from mcp_harness.contract import (
    ANALYZE_TEXT,
    PROOFREADING,
    TRANSLATE_TEXT,
    TRANSLATION,
    WORK_AVAILABLE,
    Delivery,
    Payload,
    Refusal,
    TaskCreated,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.translation import SOURCE_TEXT, TARGET_LANGUAGE
from tests.conftest import EVENT_TIMEOUT, connect, listen
from tests.spans import attribute_levels
from tests.support.tasks import (
    DRAFT,
    LANGUAGE,
    PROOFREAD,
    RESULT,
    TEXT,
    claim,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    plain_call,
    start_translation,
    text_of,
    translation_of,
    wait_created,
)

DATA = TypeAdapter(dict[str, JsonValue])
TRANSLATOR = "worker-one"
PROOFREADER = "worker-two"
WARN = 13
OTHER_TEXT = "an unrelated task"
BOUND_SECONDS = 2.0
FIRST_STEP_SECONDS = 1.0


class Listing(BaseModel):
    description: str
    input_schema: dict[str, JsonValue]
    output_schema: dict[str, JsonValue]


def proofreading_of(task_id: str) -> str:
    return f"{task_id}:{PROOFREADING}"


class TestAdd:
    @pytest.mark.asyncio
    async def test_lists_the_tool_with_what_it_takes_and_returns(self) -> None:
        async with connect(Instance.create()) as client:
            tools = await client.list_tools()

        [listed] = [each for each in tools if each.name == TRANSLATE_TEXT]
        listing = Listing.model_validate(listed, from_attributes=True)
        assert listing.description == (
            "Translate a text into another language.\n\n"
            "Workers do the work, and the call returns its result."
        )
        assert listing.input_schema["properties"] == {
            "text": {"type": "string", "minLength": 1, "description": SOURCE_TEXT},
            "language": {
                "type": "string",
                "minLength": 1,
                "description": TARGET_LANGUAGE,
            },
        }
        assert listing.input_schema["required"] == ["text", "language"]
        assert listing.output_schema["required"] == ["translation"]
        assert listing.output_schema["properties"] == {
            "translation": {
                "type": "string",
                "minLength": 1,
                "description": "The whole text in the target language.",
            }
        }

    @pytest.mark.asyncio
    async def test_announces_the_proofreading_once_the_translation_is_handed_back(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            first = await listen(client, WORK_AVAILABLE)
            task = await start_translation(client)
            second_id = proofreading_of(task.task_id)
            [translation] = await asyncio.wait_for(first, EVENT_TIMEOUT)
            early = await hand_back(client, second_id, PROOFREAD, claimant=PROOFREADER)
            second = await listen(client, WORK_AVAILABLE)
            drafted = await hand_back(client, task.task_id, DRAFT, claimant=TRANSLATOR)
            [proofreading] = await asyncio.wait_for(second, EVENT_TIMEOUT)
            checked = await hand_back(
                client, second_id, PROOFREAD, claimant=PROOFREADER
            )
            final = await ended(task)

        assert (early.is_error, text_of(early)) == (
            True,
            Refusal.NOT_WAITING.text(second_id),
        )
        assert (drafted.is_error, checked.is_error) == (False, False)
        assert translation.event_id == task.task_id
        assert DATA.validate_json(translation.model_dump_json(include={"data"})) == {
            "data": {
                "task_id": task.task_id,
                "description": TEXT,
                "step": TRANSLATION,
                "language": LANGUAGE,
            }
        }
        assert proofreading.event_id == second_id
        assert TaskCreated.parse(proofreading) == TaskCreated(
            task_id=second_id,
            description=TEXT,
            step=PROOFREADING,
            language=LANGUAGE,
            draft=DRAFT.translation,
        )
        assert final.status == "completed"
        assert outcome_of(final).structured_content == PROOFREAD
        assert attribute_levels(capfire, "task completed {task_id}", "task_id") == [
            (task.task_id, 9, True),
            (second_id, 9, True),
        ]

    @pytest.mark.asyncio
    async def test_the_proofreading_is_closed_to_the_worker_that_translated(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            task = await start_translation(client)
            second_id = proofreading_of(task.task_id)
            await wait_created(capfire, task.task_id)
            granted = await claim(client, task.task_id, TRANSLATOR)
            _ = await hand_back(client, task.task_id, DRAFT, claimant=TRANSLATOR)
            await wait_created(capfire, second_id)
            refused = await claim(client, second_id, TRANSLATOR)
            unwanted = await hand_back(client, second_id, DRAFT, claimant=TRANSLATOR)
            other = await claim(client, second_id, PROOFREADER)
            _ = await hand_back(client, second_id, PROOFREAD, claimant=PROOFREADER)
            final = await ended(task)

        assert (granted, refused, other) == ("granted", "excluded", "granted")
        assert (unwanted.is_error, text_of(unwanted)) == (
            True,
            f"task {second_id} is not open to this worker",
        )
        assert outcome_of(final).structured_content == PROOFREAD

    @pytest.mark.asyncio
    async def test_a_step_refuses_a_result_of_another_kind_and_keeps_waiting(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            task = await start_translation(client)
            await wait_created(capfire, task.task_id)
            wrong = await Delivery.complete(
                client, task.task_id, TRANSLATOR, RESULT, seconds=EVENT_TIMEOUT
            )
            right = await Delivery.complete(
                client, task.task_id, TRANSLATOR, DRAFT, seconds=EVENT_TIMEOUT
            )

        assert wrong == Delivery(
            outcome="refused", reason=Refusal.MISMATCHED.text(task.task_id)
        )
        assert right == Delivery(outcome="accepted")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failing", [TRANSLATION, PROOFREADING])
    async def test_a_failed_step_ends_the_task_with_its_message(
        self, capfire: CaptureLogfire, failing: str
    ) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            task = await start_translation(client)
            step_id = task.task_id
            await wait_created(capfire, step_id)
            if failing == PROOFREADING:
                _ = await hand_back(client, step_id, DRAFT, claimant=TRANSLATOR)
                step_id = proofreading_of(task.task_id)
                await wait_created(capfire, step_id)
            _ = await hand_back_failure(
                client, step_id, "no such language", claimant=PROOFREADER
            )
            final = await ended(task)
            later = await hand_back(
                client, proofreading_of(task.task_id), PROOFREAD, claimant=PROOFREADER
            )

        assert final.status == "completed"
        assert (outcome_of(final).is_error, outcome_of(final).text) == (
            True,
            "no such language",
        )
        assert (later.is_error, text_of(later)) == (
            True,
            Refusal.NOT_WAITING.text(proofreading_of(task.task_id)),
        )

    @pytest.mark.asyncio
    async def test_both_steps_share_one_bound(self, capfire: CaptureLogfire) -> None:
        loop = asyncio.get_running_loop()
        async with connect(
            Instance.create(result_timeout_seconds=BOUND_SECONDS)
        ) as client:
            task = await start_translation(client)
            await wait_created(capfire, task.task_id)
            await asyncio.sleep(FIRST_STEP_SECONDS)
            _ = await hand_back(client, task.task_id, DRAFT, claimant=TRANSLATOR)
            handed_back = loop.time()
            final = await ended(task)
            waited = loop.time() - handed_back

        assert outcome_of(final).text == f"no result within {BOUND_SECONDS:g}s"
        assert waited < BOUND_SECONDS
        assert attribute_levels(capfire, "task timed out {task_id}", "task_id") == [
            (proofreading_of(task.task_id), WARN, True)
        ]

    @pytest.mark.asyncio
    async def test_work_past_its_deadline_is_not_announced(
        self, capfire: CaptureLogfire
    ) -> None:
        server = Instance.create(result_timeout_seconds=0)
        async with connect(server) as worker:
            announced = await listen(worker, WORK_AVAILABLE)
            called = await plain_call(
                server, TRANSLATE_TEXT, Payload.translate(TEXT, LANGUAGE)
            )
            _ = await plain_call(server, ANALYZE_TEXT, Payload.process(OTHER_TEXT))
            [first] = await asyncio.wait_for(announced, EVENT_TIMEOUT)

        assert (called.is_error, text_of(called)) == (True, "no result within 0s")
        assert TaskCreated.parse(first).description == OTHER_TEXT
        created = attribute_levels(capfire, "task created {task_id}", "task_id")
        timed_out = attribute_levels(capfire, "task timed out {task_id}", "task_id")
        past = attribute_levels(capfire, "work past its deadline {task_id}", "task_id")
        assert [(level, ended) for _, level, ended in timed_out] == [(WARN, True)]
        assert [task_id for task_id, _, _ in timed_out] == [
            task_id for task_id, _, _ in created
        ]
        assert [level for _, level, _ in past] == [WARN]
        assert past[0][0] not in [task_id for task_id, _, _ in created]

    @pytest.mark.asyncio
    async def test_a_plain_call_returns_the_proofread_translation(
        self, capfire: CaptureLogfire
    ) -> None:
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        plain = Client(FastMCPTransport(server), mode="legacy")
        async with connect(server) as worker, plain:
            first = await listen(worker, WORK_AVAILABLE)
            call = asyncio.create_task(
                plain.call_tool(TRANSLATE_TEXT, Payload.translate(TEXT, LANGUAGE))
            )
            [created] = await asyncio.wait_for(first, EVENT_TIMEOUT)
            second_id = proofreading_of(created.event_id)
            _ = await hand_back(worker, created.event_id, DRAFT, claimant=TRANSLATOR)
            await wait_created(capfire, second_id)
            _ = await hand_back(worker, second_id, PROOFREAD, claimant=PROOFREADER)
            called = await asyncio.wait_for(call, EVENT_TIMEOUT)

        assert translation_of(called) == PROOFREAD

    @pytest.mark.asyncio
    async def test_a_plain_call_without_a_result_is_a_tool_error(self) -> None:
        server = Instance.create(result_timeout_seconds=0.05)
        called = await plain_call(
            server, TRANSLATE_TEXT, Payload.translate(TEXT, LANGUAGE)
        )

        assert (called.is_error, text_of(called)) == (True, "no result within 0.05s")
