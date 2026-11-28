"""Client-agent test doubles: a scripted model and an observable output."""

import asyncio
import io
from collections.abc import Awaitable, Callable
from typing import final, override

from pydantic import TypeAdapter
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    TextPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import CREATE_TASK, create_task_arguments
from tests.conftest import EVENT_TIMEOUT

REPLY = "created"
_RESPONSE = TypeAdapter(ModelResponse)
type BeforeToolCall = Callable[[str], Awaitable[None]]


@final
class Output(io.StringIO):
    """A text stream whose writes wake up `wait_for`."""

    def __init__(self) -> None:
        super().__init__()
        self.name = "output"
        self._written = asyncio.Event()

    @override
    def write(self, s: str, /) -> int:
        self._written.set()
        return super().write(s)

    async def wait_for(self, text: str) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            while text not in self.getvalue():
                self._written.clear()
                _ = await self._written.wait()


def _tool_call(tool_name: str, arguments: dict[str, object]) -> ModelResponse:
    # ToolCallPart's class object is typed with Any; validate a plain dict instead.
    part: dict[str, object] = {
        "part_kind": "tool-call",
        "tool_name": tool_name,
        "args": arguments,
    }
    parts: list[dict[str, object]] = [part]
    response: dict[str, object] = {"parts": parts}
    return _RESPONSE.validate_python(response)


def _prompt(request: ModelRequest) -> str | None:
    for part in request.parts:
        if part.part_kind == "user-prompt" and isinstance(part.content, str):
            return part.content
    return None


@final
class CreateTaskModel:
    """Scripted model: one create_task call per prompt, then a text reply."""

    def __init__(self, before_tool_call: BeforeToolCall | None = None) -> None:
        self.prompts: list[str] = []
        self.tool_names: list[list[str]] = []
        self._before_tool_call = before_tool_call
        self.model = FunctionModel(self._respond)

    async def _respond(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        self.tool_names.append([tool.name for tool in info.function_tools])
        last = messages[-1]
        assert last.kind == "request"
        if any(part.part_kind == "tool-return" for part in last.parts):
            return ModelResponse(parts=[TextPart(REPLY)])
        prompt = _prompt(last)
        assert prompt is not None
        self.prompts.append(prompt)
        if self._before_tool_call is not None:
            await self._before_tool_call(prompt)
        return _tool_call(CREATE_TASK, create_task_arguments(prompt))
