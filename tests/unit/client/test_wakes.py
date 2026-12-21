import asyncio
import time
from typing import Final

import pytest

from mcp_harness.client.wakes import Table, Tasks, Waiter
from mcp_harness.contract import TASK_COMPLETED, TASK_FAILED
from tests.conftest import EVENT_TIMEOUT
from tests.support.pauses import StubbornTimer

TASK: Final = "task-1"
SETTLE: Final = 0.3
SAFETY_SECONDS: Final = 3.0
LONG_PAUSE: Final = 60.0


async def elapsed(_seconds: float) -> None:
    return None


async def endless(_seconds: float) -> None:
    _ = await asyncio.Event().wait()


class TestPause:
    @pytest.mark.asyncio
    async def test_a_timer_that_elapses_ends_the_pause_without_an_ending(
        self,
    ) -> None:
        table = Table(sleep=elapsed, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            ending = await waiter.pause(LONG_PAUSE)

        assert ending is None

    @pytest.mark.asyncio
    async def test_an_ending_ends_the_pause_with_its_type(self) -> None:
        table = Table(sleep=endless, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            pausing = asyncio.create_task(waiter.pause(LONG_PAUSE))
            await asyncio.sleep(0)
            table.woken(TASK, TASK_COMPLETED)
            async with asyncio.timeout(EVENT_TIMEOUT):
                ending = await pausing

        assert ending == TASK_COMPLETED

    @pytest.mark.asyncio
    async def test_a_woken_pause_is_consumed_so_the_next_pause_waits_again(
        self,
    ) -> None:
        table = Table(sleep=endless, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            table.woken(TASK, TASK_FAILED)
            async with asyncio.timeout(EVENT_TIMEOUT):
                first = await waiter.pause(LONG_PAUSE)
            second = asyncio.create_task(waiter.pause(LONG_PAUSE))
            await asyncio.sleep(SETTLE)
            still_waiting = not second.done()
            _ = second.cancel()

        assert first == TASK_FAILED
        assert still_waiting

    @pytest.mark.asyncio
    async def test_a_pause_that_fails_ends_the_wait_with_its_error(self) -> None:
        exited = asyncio.Event()

        async def broken_pause(seconds: float) -> None:
            try:
                msg = f"the {seconds} second pause failed"
                raise RuntimeError(msg)
            finally:
                exited.set()

        table = Table(sleep=broken_pause, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            with pytest.raises(RuntimeError, match="pause failed") as failure:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await waiter.pause(LONG_PAUSE)

        assert failure.type is RuntimeError
        assert exited.is_set()

    @pytest.mark.asyncio
    async def test_a_cancel_while_a_woken_pause_cleans_up_is_not_swallowed(
        self,
    ) -> None:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        exited = asyncio.Event()

        async def slow_to_cancel(seconds: float) -> None:
            try:
                entered.set()
                await asyncio.sleep(seconds)
            except asyncio.CancelledError:
                cleaning.set()
                await asyncio.sleep(SETTLE)
                raise
            finally:
                exited.set()

        table = Table(sleep=slow_to_cancel, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            pausing = asyncio.create_task(waiter.pause(LONG_PAUSE))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await entered.wait()
            table.woken(TASK, TASK_COMPLETED)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await cleaning.wait()
            _ = pausing.cancel()
            with pytest.raises(asyncio.CancelledError):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await pausing
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await exited.wait()

        assert pausing.cancelled()

    @pytest.mark.asyncio
    async def test_a_pause_that_will_not_cancel_ends_the_wait_at_the_cleanup_bound(
        self,
    ) -> None:
        stubborn = StubbornTimer(SAFETY_SECONDS)
        table = Table(sleep=stubborn, bound=SETTLE)
        waited = 0.0

        try:
            async with table.waiting(TASK) as waiter:
                pausing = asyncio.create_task(waiter.pause(LONG_PAUSE))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await stubborn.entered.wait()
                table.woken(TASK, TASK_COMPLETED)
                started = time.monotonic()
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await pausing
                waited = time.monotonic() - started
        finally:
            stubborn.release.set()

        assert waited < EVENT_TIMEOUT / 2


class TestWake:
    @pytest.mark.asyncio
    async def test_a_wake_before_the_pause_ends_it_at_once_with_its_type(self) -> None:
        waiter = Waiter(sleep=endless, bound=EVENT_TIMEOUT)

        waiter.wake(TASK_FAILED)
        async with asyncio.timeout(EVENT_TIMEOUT):
            ending = await waiter.pause(LONG_PAUSE)

        assert ending == TASK_FAILED

    @pytest.mark.asyncio
    async def test_the_last_wake_names_the_ending(self) -> None:
        waiter = Waiter(sleep=endless, bound=EVENT_TIMEOUT)

        waiter.wake(TASK_FAILED)
        waiter.wake(TASK_COMPLETED)
        async with asyncio.timeout(EVENT_TIMEOUT):
            ending = await waiter.pause(LONG_PAUSE)

        assert ending == TASK_COMPLETED


class TestWoken:
    @pytest.mark.asyncio
    async def test_an_ending_before_the_wait_is_dropped(self) -> None:
        table = Table(sleep=elapsed, bound=EVENT_TIMEOUT)

        table.woken(TASK, TASK_COMPLETED)
        async with table.waiting(TASK) as waiter:
            ending = await waiter.pause(LONG_PAUSE)

        assert ending is None

    @pytest.mark.asyncio
    async def test_an_ending_of_another_task_wakes_nothing(self) -> None:
        table = Table(sleep=elapsed, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK) as waiter:
            table.woken("other", TASK_COMPLETED)
            ending = await waiter.pause(LONG_PAUSE)

        assert ending is None


class TestWaiting:
    @pytest.mark.asyncio
    async def test_the_wait_ends_with_the_context_so_a_later_ending_is_dropped(
        self,
    ) -> None:
        table = Table(sleep=elapsed, bound=EVENT_TIMEOUT)

        async with table.waiting(TASK):
            pass
        table.woken(TASK, TASK_COMPLETED)
        async with table.waiting(TASK) as waiter:
            ending = await waiter.pause(LONG_PAUSE)

        assert ending is None


class TestJoined:
    @pytest.mark.asyncio
    async def test_returns_when_every_task_has_ended_even_if_one_failed(self) -> None:
        async def fails() -> None:
            msg = "failed"
            raise RuntimeError(msg)

        failing = asyncio.create_task(fails())
        finishing = asyncio.create_task(asyncio.sleep(0))

        async with asyncio.timeout(EVENT_TIMEOUT):
            await Tasks.joined((failing, finishing))

        assert failing.done()
        assert finishing.done()
        _ = failing.exception()

    @pytest.mark.asyncio
    async def test_returns_at_once_for_no_tasks(self) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            await Tasks.joined(())


class TestRaiseFailure:
    @pytest.mark.asyncio
    async def test_raises_the_error_of_a_task_that_failed(self) -> None:
        async def fails() -> None:
            msg = "failed"
            raise RuntimeError(msg)

        failing = asyncio.create_task(fails())
        await Tasks.joined((failing,))

        with pytest.raises(RuntimeError, match="failed"):
            Tasks.raise_failure((failing,))

    @pytest.mark.asyncio
    async def test_ignores_a_cancelled_task_and_a_task_that_finished(self) -> None:
        cancelled = asyncio.create_task(endless(0))
        _ = cancelled.cancel()
        finished = asyncio.create_task(asyncio.sleep(0))
        await Tasks.joined((cancelled, finished))

        Tasks.raise_failure((cancelled, finished))
