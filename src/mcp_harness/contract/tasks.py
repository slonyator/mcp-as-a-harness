"""Shared MCP contract: task schemas, event payloads and protocol names."""

import re
from enum import StrEnum
from typing import Annotated, Final, Literal, Self, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.skills import Skill
from fastmcp_events import EventOccurrence, EventSubscription
from mcp.client.extension import ClientExtension
from mcp.types import CallToolRequest, CallToolRequestParams
from pydantic import (
    AliasChoices,
    BaseModel,
    Field,
    JsonValue,
    StringConstraints,
    model_validator,
)

WORK_AVAILABLE: Final = "work.available"
WORK_COMPLETED: Final = "work.completed"
WORK_FAILED: Final = "work.failed"
WORK_CANCELLED: Final = "work.cancelled"

CLAIM_WORK: Final = "claim_work"
SUBMIT_RESULT: Final = "submit_result"
ANALYZE_TEXT: Final = "analyze_text"
TRANSLATE_TEXT: Final = "translate_text"
REPORT_FAILURE: Final = "report_failure"

WORKER_TOOLS: Final = frozenset({CLAIM_WORK, SUBMIT_RESULT, REPORT_FAILURE})
"""The tools the server keeps for the sessions of workers."""

WORKER_EXTENSION: Final = "io.github.mcp-harness/worker"
"""The MCP extension a session declares to be a worker's."""

TRANSLATION: Final = "translation"
PROOFREADING: Final = "proofreading"
type Step = Literal["translation", "proofreading"]
STEPS: Final[tuple[Step, ...]] = (TRANSLATION, PROOFREADING)
"""The steps of a translation, in the order the server announces them."""

SKILL_FILE: Final = "SKILL.md"

NonEmptyStr = Annotated[str, StringConstraints(min_length=1)]


class WorkerRole(ClientExtension):
    """Declares a session as a worker's, so that it has the worker tools."""

    identifier: str = WORKER_EXTENSION


class TaskResult(BaseModel):
    """The processed output of a task."""

    summary: NonEmptyStr = Field(description="One sentence that summarizes the text.")
    keywords: list[NonEmptyStr] = Field(
        min_length=3,
        max_length=3,
        description="Exactly three keywords for the text.",
    )


class Translation(BaseModel):
    """A text in another language."""

    translation: NonEmptyStr = Field(
        description="The whole text in the target language."
    )


class _ToolOutcome(BaseModel):
    is_error: bool = Field(
        default=False, validation_alias=AliasChoices("isError", "is_error")
    )


class TaskOutput(_ToolOutcome):
    """A tool result read by callers that need the processed output."""

    structured_content: TaskResult | Translation | None = Field(
        default=None, alias="structuredContent"
    )


class TaskStatus[OutputT: _ToolOutcome = _ToolOutcome](BaseModel):
    """The status and tool error flag reported by tasks/get."""

    status: Literal["working", "input_required", "completed", "failed", "cancelled"]
    result: OutputT | None = None

    @property
    def tool_error(self) -> OutputT | None:
        """The tool result responsible for a task failure, if any."""
        if (
            self.status == "completed"
            and self.result is not None
            and self.result.is_error
        ):
            return self.result
        return None

    def outcome(self) -> Literal["working", "completed", "failed", "cancelled"]:
        """Return the effective task status."""
        if self.tool_error is not None:
            return "failed"
        if self.status == "input_required":
            return "working"
        return self.status


class TaskClaim(BaseModel):
    """The server's answer to a worker that claims a task."""

    outcome: Literal["granted", "taken", "not_waiting", "excluded"]

    @staticmethod
    async def ask[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str, claimant: str, *, seconds: float
    ) -> TaskClaim:
        """Claim `task_id` for `claimant` with a response timeout of `seconds`.

        The clock starts after the request is written. The request goes through
        the session, as `events/poll` does, so the answer is read here and the
        client fetches no tool schema to check it.

        Raises:
            ValidationError: The answer is a tool error or carries no claim.
            MCPError: The request failed, was cut or ran out of time.
        """
        request = CallToolRequest(
            params=CallToolRequestParams(
                name=CLAIM_WORK, arguments=Payload.claim(task_id, claimant)
            )
        )
        answer = await client.session.send_request(
            request, _ClaimAnswer, request_read_timeout_seconds=seconds
        )
        return answer.claim


class _ClaimAnswer(BaseModel):
    is_error: Literal[False] = Field(default=False, alias="isError")
    claim: TaskClaim = Field(alias="structuredContent")


class Refusal(StrEnum):
    """Why the server refuses a hand-back, as its tool error text words it."""

    NOT_WAITING = "not waiting"
    CLAIMED_BY_ANOTHER = "claimed by another worker"
    ANONYMOUS = "missing a worker id"
    EXCLUDED = "not open to this worker"
    MISMATCHED = "waiting for another kind of result"

    def text(self, task_id: str) -> str:
        """Build the tool error text that refuses a hand-back of `task_id`."""
        return self._sentence(task_id, self.value)

    @classmethod
    def recognises(cls, text: str, task_id: str) -> bool:
        """Whether `text` refuses a hand-back of `task_id` for any of the reasons."""
        return text in (refusal.text(task_id) for refusal in cls)

    @classmethod
    def pattern(cls) -> str:
        """A regular expression for the text of any refusal of any task."""
        reasons = "|".join(re.escape(refusal.value) for refusal in cls)
        return cls._sentence(".+", f"({reasons})")

    @staticmethod
    def _sentence(task_id: str, reason: str) -> str:
        return f"task {task_id} is {reason}"


class _Absent:
    @staticmethod
    def check(value: str | None) -> bool:
        return value is None


class TaskCreated(BaseModel):
    """A task was created; it carries what the event agent needs to process it.

    Work that is one step of a translation names the step and the target
    language, and proofreading carries the draft to check. Fields that are
    absent are left out of the event.
    """

    task_id: str
    description: NonEmptyStr
    step: Annotated[Step | None, Field(exclude_if=_Absent.check)] = None
    language: Annotated[NonEmptyStr | None, Field(exclude_if=_Absent.check)] = None
    draft: Annotated[NonEmptyStr | None, Field(exclude_if=_Absent.check)] = None

    @model_validator(mode="after")
    def _a_step_carries_its_input(self) -> Self:
        if self.step is not None and self.language is None:
            msg = "a step names its target language"
            raise ValueError(msg)
        if self.step == PROOFREADING and self.draft is None:
            msg = "proofreading carries the draft"
            raise ValueError(msg)
        return self

    @classmethod
    def parse(cls, occurrence: EventOccurrence) -> Self:
        """Validate a work.available occurrence's data as a TaskCreated payload."""
        raw = occurrence.model_dump_json(include={"data"})
        data = _TaskCreatedOccurrence.model_validate_json(raw).data
        return cls.model_validate(data, from_attributes=True)


class _TaskCreatedOccurrence(BaseModel):
    data: TaskCreated


class _TaskEnded(BaseModel):
    """A task ended; the payload names it and nothing more."""

    task_id: str

    @classmethod
    def parse(cls, occurrence: EventOccurrence) -> Self:
        """Validate an ending occurrence's data as the task it names."""
        raw = occurrence.model_dump_json(include={"data"})
        data = _TaskEndedOccurrence.model_validate_json(raw).data
        return cls.model_validate(data, from_attributes=True)


class _TaskEndedOccurrence(BaseModel):
    data: _TaskEnded


class TaskCompleted(_TaskEnded):
    """A task ended with a result."""


class TaskFailed(_TaskEnded):
    """A task ended with an error."""


class TaskCancelled(_TaskEnded):
    """A task ended because it was cancelled."""


@final
class Unconfirmed(str):
    """A cursor the server has not confirmed yet.

    A subscription starts from it and the server's first frame replaces it, so a
    stream is active once its cursor is no longer an `Unconfirmed`.
    """

    __slots__ = ()


@final
class Subscription:
    """A subscription to an event type."""

    @staticmethod
    def open[TransportT: ClientTransport](
        client: Client[TransportT], event_type: str, *, cursor: str | None = None
    ) -> EventSubscription:
        """Subscribe to an event type with push delivery, resuming after `cursor`."""
        return EventSubscription(
            client,
            event_type,
            None,
            cursor=None if cursor is None else Unconfirmed(cursor),
            max_age_ms=None,
            max_events=None,
            min_poll_interval=1.0,
            delivery="push",
        )


@final
class Payload:
    """The arguments of the task tools, as JSON objects."""

    @staticmethod
    def process(description: str) -> dict[str, JsonValue]:
        """Build analyze_text arguments."""
        return {"description": description}

    @staticmethod
    def translate(text: str, language: str) -> dict[str, JsonValue]:
        """Build translate_text arguments."""
        return {"text": text, "language": language}

    @staticmethod
    def claim(task_id: str, claimant: str) -> dict[str, JsonValue]:
        """Build claim_work arguments."""
        return {"task_id": task_id, "claimant": claimant}

    @staticmethod
    def fail(
        task_id: str, message: str, claimant: str | None = None
    ) -> dict[str, JsonValue]:
        """Build report_failure arguments."""
        return {"task_id": task_id, "message": message, "claimant": claimant}

    @staticmethod
    def complete(
        task_id: str, result: TaskResult | Translation, claimant: str | None = None
    ) -> dict[str, JsonValue]:
        """Build submit_result arguments with the result as a JSON object."""
        handed: dict[str, JsonValue]
        if isinstance(result, Translation):
            handed = {"translation": result.translation}
        else:
            keywords: list[JsonValue] = [*result.keywords]
            handed = {"summary": result.summary, "keywords": keywords}
        return {"task_id": task_id, "result": handed, "claimant": claimant}


@final
class StepId:
    """The ids of the work of a translation's steps."""

    @staticmethod
    def proofreading(task_id: str) -> str:
        """The id of the proofreading of the translation `task_id`."""
        return f"{task_id}:{PROOFREADING}"

    @staticmethod
    def parent(work_id: str) -> str:
        """The id of the translation that `work_id` belongs to, or `work_id`."""
        return work_id.removesuffix(f":{PROOFREADING}")


@final
class Instructions:
    """The instructions of a skill."""

    @staticmethod
    def read(skill: Skill) -> str:
        """Decode a skill's SKILL.md and return the body after its frontmatter.

        CRLF line endings are read as LF.

        Raises:
            ValueError: The body is empty or whitespace only.
        """
        document = skill.files[SKILL_FILE].decode().replace("\r\n", "\n")
        _, _, body = document.partition("\n---\n")
        instructions = body.strip()
        if not instructions:
            msg = f"skill {skill.name!r} has no instructions"
            raise ValueError(msg)
        return instructions
