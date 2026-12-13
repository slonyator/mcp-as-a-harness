"""Readers the client integration tests share for frames and 503 answers."""

from typing import Final

import httpx2

from mcp_harness.client.gateway import Snapshot

UNAVAILABLE: Final = b'{"detail":"MCP server unavailable"}'
WAIT_SPAN: Final = "task wait {task_id}"


def frame_of(event: dict[str, str]) -> Snapshot:
    return Snapshot.model_validate_json(event["data"])


def assert_unavailable(response: httpx2.Response) -> None:
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.content == UNAVAILABLE
