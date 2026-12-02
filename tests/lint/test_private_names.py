"""Tests for the gate that keeps tests off the private names of `mcp_harness`."""

from pathlib import Path

import pytest

from tests.lint.interface_scan import REPO_ROOT
from tests.lint.private_names import reaches, scan


class TestReaches:
    @pytest.mark.parametrize(
        ("source", "expected"),
        [
            ("from mcp_harness.pkg import _hidden\n", "_hidden"),
            ("from mcp_harness.pkg._hidden import visible\n", "_hidden"),
            ("from mcp_harness.pkg import visible as _alias, _hidden\n", "_hidden"),
            ("import mcp_harness.pkg._hidden\n", "_hidden"),
            ("def test_it(obj):\n    obj._state = 1\n", "_state"),
            ("def test_it(obj):\n    return obj._read()\n", "_read"),
            ("def test_it(obj):\n    return getattr(obj, '_state')\n", "_state"),
            ("def test_it(obj):\n    setattr(obj, '_state', 1)\n", "_state"),
            (
                "def test_it(mocker):\n    mocker.patch('mcp_harness.pkg._load')\n",
                "_load",
            ),
            ("def t(m):\n    m.setattr('mcp_harness.pkg.mod._load', None)\n", "_load"),
        ],
    )
    def test_flags_each_way_to_reach_a_private_name(
        self, source: str, expected: str
    ) -> None:
        assert [name for _, name in reaches(source)] == [expected]

    @pytest.mark.parametrize(
        "source",
        [
            "from mcp_harness.pkg import visible\n",
            "from mcp_harness.pkg import __main__ as entry\n",
            "from tests.helpers import _own\n",
            "from other import _hidden\n",
            "import other._hidden\n",
            "class Fake:\n    def get(self):\n        return self._state\n",
            "class Fake:\n    @classmethod\n    def f(cls):\n        return cls._m\n",
            "def test_it(obj):\n    return obj.__class__\n",
            "def test_it(obj):\n    return getattr(obj, 'visible')\n",
            "def test_it(obj):\n    return getattr(obj)\n",
            "def test_it(mocker):\n    mocker.patch('other._load')\n",
            "def test_it(mocker):\n    mocker.patch('mcp_harness.pkg.load')\n",
        ],
    )
    def test_ignores_public_dunder_own_and_foreign_names(self, source: str) -> None:
        assert reaches(source) == []

    def test_reports_the_line_of_each_reach(self) -> None:
        source = "x = 1\n\n\ndef test_it(obj):\n    obj._a()\n    obj._b()\n"

        assert reaches(source) == [(5, "_a"), (6, "_b")]


class TestScan:
    def test_scans_every_test_tier_but_not_the_gates(self, tmp_path: Path) -> None:
        for relative in ("tests/unit/test_a.py", "tests/e2e/b.py", "tests/lint/c.py"):
            path = tmp_path / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            _ = path.write_text("from mcp_harness import _x\n", encoding="utf-8")

        found = [reach.render() for reach in scan(tmp_path)]

        assert found == [
            "tests/e2e/b.py:1 reaches private name _x",
            "tests/unit/test_a.py:1 reaches private name _x",
        ]


def test_real_repo_reaches_no_private_name() -> None:
    assert [reach.render() for reach in scan(REPO_ROOT)] == []
