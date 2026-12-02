import re
import warnings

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
