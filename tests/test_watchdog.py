"""Exercise the suite watchdog in an isolated pytest process."""

from pathlib import Path

import pytest


def test_watchdog_reports_a_slow_test_only(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = pytester.makepyfile(
        test_probe="""
import asyncio

import pytest


def test_fast():
    pass


@pytest.mark.asyncio
async def test_slow():
    event = asyncio.Event()
    asyncio.get_running_loop().call_later(1, event.set)
    await event.wait()
"""
    )
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1]))
    monkeypatch.setenv("WATCHDOG_SECONDS", "0.2")
    monkeypatch.setenv("TMPDIR", str(pytester.path))
    monkeypatch.setenv("PYTEST_ADDOPTS", "")
    result = pytester.runpytest_subprocess(
        "-q",
        "-p",
        "tests.watchdog",
        "-o",
        "filterwarnings=error",
        "-o",
        "asyncio_default_fixture_loop_scope=function",
        timeout=15,
    )
    result.assert_outcomes(passed=2)
    path = next(pytester.path.glob("pytest-watchdog-*.txt"))
    dump = path.read_text(encoding="utf-8")
    assert dump.count("Stalled test:") == 1
    assert "test_probe.py::test_slow" in dump
    assert "test_probe.py::test_fast" not in dump
    assert "Event.wait()" in dump
    assert "most recent call first" in dump
