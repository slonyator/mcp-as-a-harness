import ast
from typing import override

import pytest

from tests.lint.conftest import (
    REPO_ROOT,
    FakeRepo,
    ViolationChecker,
    fail_on_violations,
    guide_files,
    python_files,
    python_sources,
)


class _NameChecker(ViolationChecker):
    @override
    def visit_Name(self, node: ast.Name) -> None:
        self.violations.append((node.lineno, "NAME", node.id))


def test_python_sources_skips_tool_output(repo: FakeRepo) -> None:
    repo.write("pkg/a.py", "")
    repo.write(".mypy_cache/b.py", "")
    repo.write("pkg/__pycache__/c.py", "")
    repo.write("x.egg-info/d.py", "")

    assert python_sources(repo.root) == [repo.root / "pkg" / "a.py"]


def test_guide_files_lists_root_then_nested(repo: FakeRepo) -> None:
    repo.write("src/pkg/AGENTS.md", "")
    repo.write("tests/AGENTS.md", "")

    assert guide_files(repo.root) == [
        repo.root / "AGENTS.md",
        repo.root / "src" / "pkg" / "AGENTS.md",
        repo.root / "tests" / "AGENTS.md",
    ]


def test_python_files_resolves_real_trees() -> None:
    assert REPO_ROOT / "src" / "mcp_harness" / "contract" / "tasks.py" in python_files(
        "src"
    )


def test_violation_checker_collects_from_source() -> None:
    assert _NameChecker.check_source("x = 1\n") == [(1, "NAME", "x")]


def test_fail_on_violations_passes_when_empty() -> None:
    fail_on_violations(REPO_ROOT / "a.py", [], heading="h", remedy="r")


def test_fail_on_violations_reports_each_line() -> None:
    with pytest.raises(pytest.fail.Exception) as info:
        fail_on_violations(
            REPO_ROOT / "a.py",
            [(3, "X", "bad")],
            heading="Bad {rel}:",
            remedy="Fix it.",
        )

    assert str(info.value) == "Bad a.py:\n  a.py:3: [X] bad\nFix it."
