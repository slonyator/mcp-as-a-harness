import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.contract import PROCESS_TASK, Payload
from mcp_harness.contract.upstream.tasks import ToolCall
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.tasks import ended, hand_back_when_waiting


class TestStart:
    @pytest.mark.asyncio
    async def test_returns_a_handle_that_follows_the_task_to_its_end(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            task = await ToolCall.start(
                client, PROCESS_TASK, Payload.process("Some text.")
            )
            await hand_back_when_waiting(client, capfire, task.task_id)
            final = await ended(task)

        assert final.status == "completed"
