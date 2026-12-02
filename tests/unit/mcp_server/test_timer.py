import asyncio
from typing import final

import pytest

from mcp_harness.mcp_server.timer import (
    AUTONOMOUS_DELAY_ENV,
    DEFAULT_AUTONOMOUS_DELAY_SECONDS,
    AutonomousTimer,
    read_autonomous_delay,
)
from tests.conftest import EVENT_TIMEOUT


@final
class Fired:
    """A timer callback that counts its calls and signals the first one."""

    def __init__(self) -> None:
        self.count = 0
        self.event = asyncio.Event()

    async def __call__(self) -> None:
        self.count += 1
        self.event.set()


class TestReadAutonomousDelay:
    @pytest.mark.parametrize(
        "environ",
        [{}, {AUTONOMOUS_DELAY_ENV: ""}, {AUTONOMOUS_DELAY_ENV: "  "}],
        ids=["unset", "empty", "blank"],
    )
    def test_an_unset_or_blank_value_is_the_default(
        self, environ: dict[str, str]
    ) -> None:
        assert read_autonomous_delay(environ) == DEFAULT_AUTONOMOUS_DELAY_SECONDS

    @pytest.mark.parametrize(("raw", "expected"), [("0", 0.0), (" 2.5 ", 2.5)])
    def test_a_non_negative_number_is_the_delay(
        self, raw: str, expected: float
    ) -> None:
        assert read_autonomous_delay({AUTONOMOUS_DELAY_ENV: raw}) == expected

    @pytest.mark.parametrize("raw", ["-1", "abc", "nan", "inf"])
    def test_an_invalid_value_exits_naming_the_variable_and_the_value(
        self, raw: str
    ) -> None:
        with pytest.raises(SystemExit) as raised:
            _ = read_autonomous_delay({AUTONOMOUS_DELAY_ENV: raw})

        assert str(raised.value) == (
            f"{AUTONOMOUS_DELAY_ENV} must be a non-negative number, got {raw!r}"
        )


class TestRunning:
    @pytest.mark.asyncio
    async def test_a_delay_fires_the_callback_once(self) -> None:
        fired = Fired()

        async with AutonomousTimer(fired, 0).running():
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await fired.event.wait()

        assert fired.count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("delay", [None, 30.0], ids=["no-delay", "pending-delay"])
    async def test_does_not_fire_without_or_before_its_delay(
        self, delay: float | None
    ) -> None:
        """A zero-delay timer entered second is the barrier: once it has fired,
        the timer under test has had the same turns of the event loop."""
        fired = Fired()
        barrier = Fired()

        async with (
            AutonomousTimer(fired, delay).running(),
            AutonomousTimer(barrier, 0).running(),
        ):
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await barrier.event.wait()

        assert fired.count == 0
