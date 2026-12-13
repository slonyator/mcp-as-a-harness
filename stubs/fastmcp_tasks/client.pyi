from fastmcp import Client
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import ClientTransport
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from pydantic import JsonValue

class ToolTask:
    def __init__[TransportT: ClientTransport](
        self,
        client: Client[TransportT],
        tool_name: str,
        create_result: ClientCreateTaskResult,
        *,
        raise_on_error: bool = True,
        pinned_version: str | None = None,
    ) -> None: ...
    @property
    def task_id(self) -> str: ...
    @property
    def create_result(self) -> ClientCreateTaskResult: ...
    async def status(self) -> ClientGetTaskResult: ...
    async def wait(self, *, state: str | None = None) -> ClientGetTaskResult: ...
    async def result(self) -> CallToolResult: ...
    async def cancel(self) -> None: ...

async def call_tool_task[TransportT: ClientTransport](
    client: Client[TransportT],
    name: str,
    arguments: dict[str, JsonValue] | None = None,
    *,
    raise_on_error: bool = True,
) -> ToolTask: ...
