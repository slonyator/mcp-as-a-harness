"""Failing and held lookups and status reads for the watch of a Task's ending."""

import asyncio
from collections import defaultdict
from functools import partial
from typing import final, override

import pytest
from docket import Docket, Execution
from fastmcp import FastMCP
from fastmcp_tasks.models import GetTaskResult
from mcp import MCPError


class InjectedLookupError(Exception):
    pass


@final
class LookupFaults:
    """A Docket whose execution lookups can be made to fail once, per Task."""

    def __init__(self) -> None:
        self.armed = False
        self.failed = asyncio.Event()
        self.subscribed: defaultdict[str, asyncio.Event] = defaultdict(asyncio.Event)

    def docket(self, monkeypatch: pytest.MonkeyPatch) -> type[Docket]:
        faults = self

        @final
        class FaultyDocket(Docket):
            @override
            async def get_execution(self, key: str) -> Execution | None:
                if faults.armed:
                    faults.armed = False
                    faults.failed.set()
                    raise InjectedLookupError
                execution = await super().get_execution(key)
                if execution is not None:
                    subscribed = faults.subscribed[key.split(":")[1]]
                    original = execution.subscribe

                    monkeypatch.setattr(
                        execution, "subscribe", partial(original, ready=subscribed)
                    )
                return execution

        return FaultyDocket


@final
class HeldLookups:
    """A Docket whose execution lookups wait until they are released."""

    def __init__(self) -> None:
        self.released = asyncio.Event()

    def docket(self) -> type[Docket]:
        held = self

        @final
        class SlowDocket(Docket):
            @override
            async def get_execution(self, key: str) -> Execution | None:
                _ = await held.released.wait()
                return await super().get_execution(key)

        return SlowDocket


@final
class FailingStatusReads:
    """The status read of an ending, failing with one given MCP error."""

    def __init__(self, code: int, message: str) -> None:
        self.error = MCPError(code, message)
        self.attempted = asyncio.Event()

    async def read(self, _server: FastMCP[None], _task_id: str) -> GetTaskResult:
        self.attempted.set()
        raise self.error
