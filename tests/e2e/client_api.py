"""Typed calls to the client agent's HTTP API."""

import asyncio
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import httpx2
from pydantic import BaseModel, TypeAdapter

from mcp_harness.client.gateway import Snapshot

LOGGER = logging.getLogger(__name__)
_PAYLOAD: Final = TypeAdapter(dict[str, str])


class _Created(BaseModel):
    task_id: str
    reply: str | None


@dataclass(frozen=True)
class Streamed:
    """One posted text: the new task's ID and the snapshot that /events delivered."""

    task_id: str
    task: Snapshot
    event: str


async def post_task(http: httpx2.AsyncClient, text: str) -> str:
    """Start a task and return the receipt ID."""
    started = time.monotonic()
    response = await http.post(
        "/tasks",
        content=_PAYLOAD.dump_json({"text": text}),
        headers={"content-type": "application/json"},
    )
    assert response.status_code == 201, response.text
    receipt = _Created.model_validate_json(response.content)
    LOGGER.info(
        "POST /tasks returned 201 for %s in %.3f s",
        receipt.task_id,
        time.monotonic() - started,
    )
    return receipt.task_id


async def frames(lines: AsyncIterator[str]) -> AsyncIterator[list[str]]:
    """Group SSE fields at blank lines, leaving comments out."""
    frame: list[str] = []
    async for line in lines:
        if not line:
            yield frame
            frame = []
        elif not line.startswith(":"):
            frame.append(line)


async def find_task(lines: AsyncIterator[str], task_id: str) -> Streamed:
    """Read the complete SSE frame for the task."""
    async for frame in frames(lines):
        fields = [line.split(":", 1) for line in frame if ":" in line]
        headers = {key: value.removeprefix(" ") for key, value in fields}
        if headers.get("id") == task_id:
            data = "\n".join(
                value.removeprefix(" ") for key, value in fields if key == "data"
            )
            task = Snapshot.model_validate_json(data)
            assert task.task_id == task_id
            return Streamed(task_id, task, headers["event"])
    msg = f"event stream ended before task {task_id} arrived"
    raise RuntimeError(msg)


@dataclass(frozen=True)
class Following:
    """An HTTP client to the client agent and the lines of its open /events stream."""

    http: httpx2.AsyncClient
    lines: AsyncIterator[str]

    async def post(self, text: str) -> Streamed:
        """POST text and wait for the task's outcome on the stream."""
        task_id = await post_task(self.http, text)
        return await find_task(self.lines, task_id)

    async def post_and_cancel(self, text: str) -> tuple[int, Streamed]:
        """Cancel as soon as the POST returns and capture the published outcome."""
        task_id = await post_task(self.http, text)
        response = await self.http.delete(f"/tasks/{task_id}")
        assert response.status_code == 204, response.text
        return response.status_code, await find_task(self.lines, task_id)


@asynccontextmanager
async def following(base_url: str, limit: float) -> AsyncGenerator[Following]:
    """Open /events on the client agent before any task is posted."""
    async with (
        asyncio.timeout(limit),
        httpx2.AsyncClient(base_url=base_url, timeout=limit) as http,
        http.stream("GET", "/events") as events,
    ):
        _ = events.raise_for_status()
        yield Following(http, events.aiter_lines())


async def read_task(base_url: str, task_id: str) -> Snapshot:
    """GET one task."""
    async with httpx2.AsyncClient(base_url=base_url) as http:
        response = await http.get(f"/tasks/{task_id}")
    _ = response.raise_for_status()
    return Snapshot.model_validate_json(response.content)
