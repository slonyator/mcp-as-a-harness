import pytest

from mcp_harness.contract import (
    TASK_CREATED,
)
from tests.support.client import (
    created_task_id,
)
from tests.support.sessions import (
    close,
    next_id,
    session_and_worker,
)

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


class TestCursor:
    @pytest.mark.asyncio
    async def test_moves_with_the_delivered_occurrences(self) -> None:
        async with session_and_worker() as (session, other):
            feed = await session.follow(TASK_CREATED)
            start = feed.cursor
            occurrences = aiter(feed)
            done = await created_task_id(other, "One.")
            received = await next_id(occurrences)
            await close(occurrences)
        assert received == done
        assert start is not None
        assert feed.cursor not in {None, start}

    @pytest.mark.asyncio
    async def test_is_at_the_last_occurrence_as_soon_as_the_feed_is_closed(
        self,
    ) -> None:
        async with session_and_worker() as (session, other):
            feed = await session.follow(TASK_CREATED)
            start = feed.cursor
            occurrences = aiter(feed)
            _ = await created_task_id(other, "One.")
            _ = await next_id(occurrences)
            await close(occurrences)
            closed_at = feed.cursor
        assert start is not None
        assert closed_at not in {None, start}
