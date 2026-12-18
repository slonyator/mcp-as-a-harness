"""Hold the Docket commit of one Task after its body has returned."""

import asyncio
from typing import final

import docket
import pytest
from fastmcp_tasks.keys import parse_task_key


@final
class HeldCommit:
    """Blocks `Execution.mark_as_completed` of the Task named by `task_id`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Patch the commit; every other execution commits as usual."""
        self.task_id = ""
        self.entered = asyncio.Event()
        self.released = asyncio.Event()
        committed = docket.Execution.mark_as_completed

        async def held(
            execution: docket.Execution, result_key: str | None = None
        ) -> None:
            if parse_task_key(execution.key)["client_task_id"] == self.task_id:
                self.entered.set()
                _ = await self.released.wait()
            await committed(execution, result_key)

        monkeypatch.setattr(docket.Execution, "mark_as_completed", held)
