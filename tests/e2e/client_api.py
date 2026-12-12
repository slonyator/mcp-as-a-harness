"""Typed calls to the client agent's HTTP API."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Final

import httpx2
from pydantic import BaseModel, TypeAdapter

from mcp_harness.client.gateway import Snapshot

_DATA: Final = "data: "
_PAYLOAD: Final = TypeAdapter(dict[str, str])


class _Created(BaseModel):
    task_id: str
    reply: str | None


@dataclass(frozen=True)
class Streamed:
    """One posted text: the new task's ID and the snapshot that /events delivered."""

    task_id: str
    task: Snapshot


async def _post_task(http: httpx2.AsyncClient, text: str) -> str:
    response = await http.post(
        "/tasks",
        content=_PAYLOAD.dump_json({"text": text}),
        headers={"content-type": "application/json"},
    )
    _ = response.raise_for_status()
    return _Created.model_validate_json(response.content).task_id


async def _find_task(lines: AsyncIterator[str], task_id: str) -> Snapshot:
    async for line in lines:
        if line.startswith(_DATA):
            task = Snapshot.model_validate_json(line.removeprefix(_DATA))
            if task.task_id == task_id:
                return task
    msg = f"event stream ended before task {task_id} arrived"
    raise RuntimeError(msg)


async def submit(base_url: str, text: str, limit: float) -> Streamed:
    """Subscribe to /events, POST `text` and wait for the completed task."""
    async with (
        asyncio.timeout(limit),
        httpx2.AsyncClient(base_url=base_url, timeout=limit) as http,
        http.stream("GET", "/events") as events,
    ):
        _ = events.raise_for_status()
        task_id = await _post_task(http, text)
        return Streamed(task_id, await _find_task(events.aiter_lines(), task_id))


async def read_task(base_url: str, task_id: str) -> Snapshot:
    """GET one task."""
    async with httpx2.AsyncClient(base_url=base_url) as http:
        response = await http.get(f"/tasks/{task_id}")
    _ = response.raise_for_status()
    return Snapshot.model_validate_json(response.content)
