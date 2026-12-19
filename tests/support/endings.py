"""A server events extension that drops, relabels or forges Task endings."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import final, override

import pytest
from fastmcp_events import EventsExtension
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import TaskCancelled, TaskCompleted, TaskFailed
from tests.conftest import EVENT_TIMEOUT

type Ending = type[TaskCompleted | TaskFailed | TaskCancelled]


@final
class Endings:
    """Choose what the server's events extension does with a Task's ending."""

    def __init__(self) -> None:
        self.dropped: list[str] = []
        self._dropping: set[str] = set()
        self._relabelled: dict[str, Ending] = {}
        self._emits: list[Callable[[BaseModel, str], Awaitable[None]]] = []
        self._forged = 0
        self._arrived = asyncio.Event()

    def drop(self, task_id: str) -> None:
        """Do not emit the ending of `task_id`; record that it was dropped."""
        self._dropping.add(task_id)

    def relabel(self, task_id: str, kind: Ending) -> None:
        """Emit the ending of `task_id` as `kind`, keeping its event id."""
        self._relabelled[task_id] = kind

    async def dropped_ending(self, task_id: str) -> None:
        """Wait until the ending of `task_id` was dropped."""
        async with asyncio.timeout(EVENT_TIMEOUT):
            while task_id not in self.dropped:
                self._arrived.clear()
                _ = await self._arrived.wait()

    async def forge(self, task_id: str, kind: Ending) -> str:
        """Emit an ending of `task_id` with an event id of its own; return the id."""
        if not self._emits:
            msg = "the server has not created its events extension"
            raise RuntimeError(msg)
        self._forged += 1
        event_id = f"{task_id}:forged-{self._forged}"
        for emit in self._emits:
            await emit(kind(task_id=task_id), event_id)
        return event_id

    def patch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Use this extension where the MCP server builds its events."""
        monkeypatch.setattr(
            "mcp_harness.mcp_server.server.EventsExtension", self.extension()
        )

    def extension(self) -> type[EventsExtension]:
        """An events extension that applies the choices on entry to `emit`."""
        endings = self

        @final
        class ChosenEvents(EventsExtension):
            def __init__(self) -> None:
                super().__init__()
                endings.bind(self.forged)

            async def forged(self, payload: BaseModel, event_id: str) -> None:
                await super().emit(
                    payload, event_id=event_id, timestamp=None, meta=None
                )

            @override
            async def emit(
                self,
                payload: BaseModel,
                *,
                event_id: str | None = None,
                timestamp: datetime | None = None,
                meta: dict[str, JsonValue] | None = None,
            ) -> None:
                chosen = endings.chosen(payload, event_id)
                if chosen is None:
                    return
                await super().emit(
                    chosen, event_id=event_id, timestamp=timestamp, meta=meta
                )

        return ChosenEvents

    def bind(self, emit: Callable[[BaseModel, str], Awaitable[None]]) -> None:
        """Forge endings through `emit`, as well as through those bound before."""
        self._emits.append(emit)

    def chosen(self, payload: BaseModel, event_id: str | None) -> BaseModel | None:
        """`payload` as the server should emit it, or `None` when it is dropped."""
        if (
            not isinstance(payload, (TaskCompleted, TaskFailed, TaskCancelled))
            or event_id != f"{payload.task_id}:ended"
        ):
            return payload
        if payload.task_id in self._dropping:
            self.dropped.append(payload.task_id)
            self._arrived.set()
            return None
        kind = self._relabelled.get(payload.task_id)
        return payload if kind is None else kind(task_id=payload.task_id)
