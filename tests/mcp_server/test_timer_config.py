import pytest

from mcp_harness.mcp_server.timer import AUTONOMOUS_DELAY_ENV, read_autonomous_delay


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({}, 30.0),
        ({AUTONOMOUS_DELAY_ENV: ""}, 30.0),
        ({AUTONOMOUS_DELAY_ENV: "0"}, 0.0),
        ({AUTONOMOUS_DELAY_ENV: " 2.5 "}, 2.5),
    ],
)
def test_read_autonomous_delay_accepts(
    environ: dict[str, str], expected: float
) -> None:
    assert read_autonomous_delay(environ) == expected


@pytest.mark.parametrize("raw", ["-1", "abc", "nan", "inf"])
def test_read_autonomous_delay_rejects(raw: str) -> None:
    with pytest.raises(SystemExit) as raised:
        _ = read_autonomous_delay({AUTONOMOUS_DELAY_ENV: raw})
    assert AUTONOMOUS_DELAY_ENV in str(raised.value)
    assert repr(raw) in str(raised.value)
