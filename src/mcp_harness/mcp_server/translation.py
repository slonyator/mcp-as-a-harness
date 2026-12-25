"""The translation tool: one call, two steps, each for a worker of its own."""

from typing import Annotated, Final, Protocol, cast, final

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.tools import ToolResult
from fastmcp.utilities.json_schema import compress_schema
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_tasks.context import get_task_context
from mcp.types import ToolAnnotations
from pydantic import Field, JsonValue

from mcp_harness.contract import (
    PROOFREADING,
    TRANSLATION,
    NonEmptyStr,
    StepId,
    TaskCreated,
    TaskResult,
    Translation,
)

SOURCE_TEXT: Final = "The full text to translate, not a shortened version of it."
TARGET_LANGUAGE: Final = "The language to translate the text into, such as German."


class Waiting(Protocol):
    """What the steps need of the server's waiting task bodies."""

    @staticmethod
    def task_id() -> str:
        """The id of the running MCP Task, or a new id for a plain call."""
        ...

    def bound(self) -> float:
        """The time on the running loop at which a wait that starts now ends."""
        ...

    async def wait[ResultT: (TaskResult, Translation)](
        self,
        created: TaskCreated,
        *,
        result: type[ResultT],
        excluded: str | None = None,
        until: float | None = None,
    ) -> tuple[ResultT, str | None]:
        """Announce the work and wait for its hand-back and who handed it back."""
        ...


@final
class Steps:
    """The steps of a translation, announced one after the other."""

    @staticmethod
    def _schema() -> dict[str, JsonValue]:
        schema = cast(
            "dict[str, JsonValue]",
            Translation.model_json_schema(mode="serialization"),
        )
        return cast("dict[str, JsonValue]", compress_schema(schema, prune_titles=True))

    @staticmethod
    def add(mcp: FastMCP[None], waiting: Waiting) -> None:
        """Add the translation tool to `mcp`.

        The tool announces the translation, and the proofreading only once a
        worker has handed the translation back. The worker that translated is
        excluded from the proofreading, and one bound holds for both steps.
        """

        async def translate_text(
            text: Annotated[NonEmptyStr, Field(description=SOURCE_TEXT)],
            language: Annotated[NonEmptyStr, Field(description=TARGET_LANGUAGE)],
        ) -> Translation | ToolResult:
            """Translate a text into another language.

            Workers do the work, and the call returns its result.
            """
            task_id = waiting.task_id()
            until = waiting.bound()
            try:
                draft, translator = await waiting.wait(
                    TaskCreated(
                        task_id=task_id,
                        description=text,
                        step=TRANSLATION,
                        language=language,
                    ),
                    result=Translation,
                    until=until,
                )
                proofread, _ = await waiting.wait(
                    TaskCreated(
                        task_id=StepId.proofreading(task_id),
                        description=text,
                        step=PROOFREADING,
                        language=language,
                        draft=draft.translation,
                    ),
                    result=Translation,
                    excluded=translator,
                    until=until,
                )
            except ToolError as error:
                if get_task_context() is not None:
                    raise
                return ToolResult(content=str(error), is_error=True)
            return proofread

        _ = mcp.tool(
            translate_text,
            task=TaskConfig(mode="optional"),
            output_schema=Steps._schema(),
            annotations=ToolAnnotations(
                read_only_hint=False, destructive_hint=False, open_world_hint=False
            ),
        )
