"""Shared MCP contract: task schemas, event payloads and protocol names."""

from mcp_harness.contract.connection import (
    PROTOCOL_ERROR,
    RETRY_INTERVAL_SECONDS,
    Feed,
    Session,
    Sleep,
    UnavailableError,
)
from mcp_harness.contract.tasks import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    SKILL_FILE,
    SKILL_NAME,
    SKILL_URI,
    TASK_CREATED,
    Instructions,
    NonEmptyStr,
    Payload,
    Subscription,
    TaskCreated,
    TaskResult,
    Unconfirmed,
)

__all__ = [
    "COMPLETE_TASK",
    "FAIL_TASK",
    "PROCESS_TASK",
    "PROTOCOL_ERROR",
    "RETRY_INTERVAL_SECONDS",
    "SKILL_FILE",
    "SKILL_NAME",
    "SKILL_URI",
    "TASK_CREATED",
    "Feed",
    "Instructions",
    "NonEmptyStr",
    "Payload",
    "Session",
    "Sleep",
    "Subscription",
    "TaskCreated",
    "TaskResult",
    "UnavailableError",
    "Unconfirmed",
]
