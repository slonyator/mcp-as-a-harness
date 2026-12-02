from typing import Final

import pytest
from pydantic import TypeAdapter
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client_agent.api import create_app
from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    Task,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import REPLY, CreateTaskModel
from tests.conftest import connect

pytestmark = pytest.mark.asyncio

STRINGS: Final = TypeAdapter(dict[str, str])
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


async def test_post_tasks_creates_a_pending_task_and_returns_its_id() -> None:
    server = create_server()
    scripted = CreateTaskModel()
    app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
    async with serving(app) as served, connect(server) as observer:
        response = await served.post_task({"text": "Summarize this text."})
        body = STRINGS.validate_json(response.content)
        arguments = get_task_arguments(body["task_id"])
        task = task_from_result(await observer.call_tool(GET_TASK, arguments))
    assert response.status_code == 201
    assert body == {"task_id": task.task_id, "reply": REPLY}
    assert scripted.prompts == ["Summarize this text."]
    assert task.description == "Summarize this text."
    assert task.status == "pending"
    assert scripted.tool_names == [[CREATE_TASK], [CREATE_TASK]]


@pytest.mark.parametrize("payload", [{"text": ""}, {"text": " \n\t "}, {}])
async def test_post_tasks_rejects_blank_text_without_running_the_model(
    payload: dict[str, str],
) -> None:
    server = create_server()
    scripted = CreateTaskModel()
    app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
    async with serving(app) as served:
        rejected = await served.post_task(payload)
        assert scripted.tool_names == []
        accepted = await served.post_task({"text": "  Some text.  "})
    assert rejected.status_code == 422
    assert accepted.status_code == 201
    assert scripted.prompts == ["Some text."]


def _only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I created task 1234.")])


async def test_post_tasks_fails_when_the_model_creates_no_task() -> None:
    server = create_server()
    model = FunctionModel(_only_talks)
    app = create_app(lambda: connect(server), server, model, attempts=1)
    async with serving(app) as served:
        response = await served.post_task({"text": "Some text."})
    assert response.status_code == 502
    assert STRINGS.validate_json(response.content) == {
        "detail": "The model did not create a task"
    }


async def test_get_task_returns_the_task_from_the_mcp_server() -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    async with serving(app) as served, connect(server) as other:
        arguments = create_task_arguments("Created elsewhere.")
        created = task_from_result(await other.call_tool(CREATE_TASK, arguments))
        pending = await served.http.get(f"/tasks/{created.task_id}")
        completion = complete_task_arguments(created.task_id, RESULT)
        _ = await other.call_tool(COMPLETE_TASK, completion)
        completed = await served.http.get(f"/tasks/{created.task_id}")
    assert pending.status_code == 200
    assert Task.model_validate_json(pending.content) == created
    assert completed.status_code == 200
    assert Task.model_validate_json(completed.content) == Task(
        task_id=created.task_id,
        description="Created elsewhere.",
        status="completed",
        result=RESULT,
    )


async def test_get_unknown_task_is_not_found() -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    async with serving(app) as served:
        response = await served.http.get("/tasks/nope")
    assert response.status_code == 404
    assert STRINGS.validate_json(response.content) == {
        "detail": "Unknown task_id: nope"
    }
