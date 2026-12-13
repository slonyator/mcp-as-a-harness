import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.contract import PROCESS_TASK, process_task_arguments
from mcp_harness.contract.upstream.tasks import call_tool_task
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.tasks import ended, hand_back_when_waiting


class TestCallToolTask:
    @pytest.mark.asyncio
    async def test_returns_a_handle_that_follows_the_task_to_its_end(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            task = await call_tool_task(
                client, PROCESS_TASK, process_task_arguments("Some text.")
            )
            await hand_back_when_waiting(client, capfire, task.task_id)
            final = await ended(task)

        assert final.status == "completed"
