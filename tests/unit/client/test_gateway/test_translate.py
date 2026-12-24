import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client.gateway import (
    START_REFUSED,
    Snapshot,
    StartRefusedError,
    TaskServer,
)
from mcp_harness.contract import PROOFREADING, Session
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.tasks import (
    DRAFT,
    LANGUAGE,
    PROOFREAD,
    TEXT,
    hand_back_when_waiting,
)


class TestTranslate:
    @pytest.mark.asyncio
    async def test_starts_translate_text_and_follows_it_to_the_proofread_translation(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as worker,
        ):
            server = TaskServer(session)
            task_id = await server.translate(TEXT, LANGUAGE)
            working = await server.read(task_id)
            await hand_back_when_waiting(
                worker, capfire, task_id, DRAFT, claimant="translator"
            )
            await hand_back_when_waiting(
                worker,
                capfire,
                f"{task_id}:{PROOFREADING}",
                PROOFREAD,
                claimant="proofreader",
            )
            ended = await server.follow(task_id)

        assert working == Snapshot(task_id=task_id, status="working")
        assert ended == Snapshot(task_id=task_id, status="completed", result=PROOFREAD)

    @pytest.mark.asyncio
    async def test_a_translation_the_server_refuses_starts_no_task(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with Session(lambda: connect(mcp), attempts=1) as session:
            with pytest.raises(StartRefusedError, match=START_REFUSED):
                _ = await TaskServer(session).translate(TEXT, "")
