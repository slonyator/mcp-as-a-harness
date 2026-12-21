import os
import re
import warnings
from pathlib import Path

import pytest

from tests.conftest import tolerate_unclosed_push_stream

type Filter = tuple[
    str,
    re.Pattern[str] | None,
    type[Warning] | tuple[type[Warning], ...],
    re.Pattern[str] | None,
    int,
]


def filters() -> list[Filter]:
    return list(warnings.filters)


def test_ignores_only_the_unclosed_receive_stream_warning() -> None:
    before = filters()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with tolerate_unclosed_push_stream():
            warnings.warn(
                "Unclosed <MemoryObjectReceiveStream at 0x1>", ResourceWarning, 1
            )
            with pytest.raises(ResourceWarning, match="Unclosed <file"):
                warnings.warn("Unclosed <file at 0x1>", ResourceWarning, 1)
            with pytest.raises(UserWarning, match="Unclosed <MemoryObject"):
                warnings.warn(
                    "Unclosed <MemoryObjectReceiveStream at 0x1>", stacklevel=1
                )
    assert filters() == before


def test_nested_and_out_of_order_scopes_keep_protection() -> None:
    before = filters()
    outer = tolerate_unclosed_push_stream()
    inner = tolerate_unclosed_push_stream()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        outer.__enter__()
        inner.__enter__()
        _ = outer.__exit__(None, None, None)
        warnings.warn("Unclosed <MemoryObjectReceiveStream at 0x2>", ResourceWarning, 1)
        _ = inner.__exit__(None, None, None)
        with pytest.raises(ResourceWarning):
            warnings.warn(
                "Unclosed <MemoryObjectReceiveStream at 0x2>", ResourceWarning, 1
            )
    assert filters() == before


WARNS = """
import warnings
from pathlib import Path


def test_warns():
    warnings.warn_explicit(
        {message!r}, ResourceWarning, "memory.py", 1, module={module!r}
    )
"""
ANYIO_MEMORY = "anyio.streams.memory"
SEND_STREAM = "Unclosed <MemoryObjectSendStream at 7f3a>"


@pytest.mark.parametrize(
    ("message", "module", "passed"),
    [
        (SEND_STREAM, ANYIO_MEMORY, 1),
        ("Unclosed <MemoryObjectSendStreamExtra at f>", ANYIO_MEMORY, 0),
        (SEND_STREAM, "project.module", 0),
        (f"{SEND_STREAM} and more", ANYIO_MEMORY, 0),
    ],
)
def test_ignores_only_the_anyio_send_stream_warning(
    pytester: pytest.Pytester, message: str, module: str, passed: int
) -> None:
    _ = pytester.makeconftest(
        "from tests.conftest import pytest_collection_modifyitems"
    )
    _ = pytester.makepyfile(WARNS.format(message=message, module=module))
    result = pytester.runpytest(
        "-W",
        "error::ResourceWarning",
        "-p",
        "no:cacheprovider",
        "-p",
        "no:tach",
        "-p",
        "no:asyncio",
    )
    result.assert_outcomes(passed=passed, failed=1 - passed)


HOLDS = """
import anyio
from tests.conftest import tolerate_unclosed_push_stream


def test_holds_an_open_stream():
    with tolerate_unclosed_push_stream():
        send, receive = anyio.create_memory_object_stream[int](1)
        {closed}.close()
        held = [{held}]
        held.append(held)
"""


@pytest.mark.parametrize(("held", "closed"), [("send", "receive"), ("receive", "send")])
def test_a_stream_the_test_still_holds_after_the_scope_does_not_fail_the_run(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, held: str, closed: str
) -> None:
    root = Path(__file__).parent.parent
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(root), str(root / "src")]))
    _ = pytester.makeconftest(
        "from tests.conftest import collect_held_streams, pytest_collection_modifyitems"
    )
    _ = pytester.makepyfile(HOLDS.format(held=held, closed=closed))
    result = pytester.runpytest_subprocess(
        "-W", "error", "-p", "no:cacheprovider", "-p", "no:tach", "-p", "no:asyncio"
    )
    result.assert_outcomes(passed=1)
    assert result.ret == pytest.ExitCode.OK
