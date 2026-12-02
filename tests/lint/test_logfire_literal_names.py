"""A `logfire` span or log record is named by a plain string literal.

The name is the message template, which Logfire groups records by and which
`test_span_names.py` matches against the tests; a name built at run time is
invisible to both. Values go in keyword attributes, as a real value rather
than an f-string, so they stay structured.

- **LOG001:** the first argument of `logfire.span(...)` or a level function is
  not a string literal, or is an f-string.
- **LOG002:** a keyword argument is an f-string.
"""

import ast
from pathlib import Path
from typing import override

import pytest

from tests.lint.conftest import (
    REPO_ROOT,
    FakeRepo,
    ViolationChecker,
    fail_on_violations,
    is_logfire_opener,
    python_files,
    python_sources,
)

SCANNED_TREES = ("src", "tests")
"""The trees scanned for logfire calls; widen by adding a tree name."""


class LogfireNameChecker(ViolationChecker):
    """Collect (lineno, code, detail) violations of the logfire naming rules."""

    @override
    def visit_Call(self, node: ast.Call) -> None:
        if is_logfire_opener(node):
            self._check(node)
        self.generic_visit(node)

    def _check(self, node: ast.Call) -> None:
        name = node.args[0] if node.args else None
        if not (isinstance(name, ast.Constant) and isinstance(name.value, str)):
            self.violations.append(
                (node.lineno, "LOG001", "name is not a string literal")
            )
        self.violations.extend(
            (keyword.value.lineno, "LOG002", f"f-string for `{keyword.arg}`")
            for keyword in node.keywords
            if isinstance(keyword.value, ast.JoinedStr)
        )


_SOURCE_FILES = python_files(*SCANNED_TREES)


def test_source_files_resolved() -> None:
    assert REPO_ROOT / "src" / "mcp_harness" / "telemetry.py" in _SOURCE_FILES


@pytest.mark.parametrize(
    "path",
    _SOURCE_FILES,
    ids=[str(p.relative_to(REPO_ROOT)) for p in _SOURCE_FILES],
)
def test_logfire_calls_use_literal_names(path: Path) -> None:
    fail_on_violations(
        path,
        LogfireNameChecker.check_source(path.read_text(encoding="utf-8")),
        heading="Logfire calls in {rel} break the naming rules:",
        remedy="Name it with a string literal template and pass values as keywords.",
    )


class TestLogfireNameChecker:
    @pytest.mark.parametrize(
        "source",
        [
            "logfire.info(f'done {x}')\n",
            "logfire.span(name)\n",
            "logfire.warning('a' + 'b')\n",
            "logfire.exception()\n",
            "logfire.info(1)\n",
        ],
    )
    def test_flags_a_name_that_is_not_a_literal(self, source: str) -> None:
        codes = [code for _, code, _ in LogfireNameChecker.check_source(source)]

        assert codes == ["LOG001"]

    def test_flags_an_f_string_attribute(self) -> None:
        source = "logfire.info('done {x}', x=f'{y}', z=2)\n"

        assert LogfireNameChecker.check_source(source) == [
            (1, "LOG002", "f-string for `x`")
        ]

    @pytest.mark.parametrize(
        "source",
        [
            "logfire.info('done {x}', x=1)\n",
            "with logfire.span('run {x}', x=1):\n    pass\n",
            "other.info(f'{x}')\n",
            "logfire.configure(service_name=f'{x}')\n",
            "info(f'{x}')\n",
        ],
    )
    def test_ignores_compliant_and_unrelated_calls(self, source: str) -> None:
        assert LogfireNameChecker.check_source(source) == []

    def test_a_fake_tree_is_scanned_from_disk(self, repo: FakeRepo) -> None:
        repo.write("src/ok.py", "logfire.info('fine')\n")
        repo.write("src/bad.py", "logfire.info(f'{x}')\n")

        flagged = [
            path.name
            for path in python_sources(repo.root / "src")
            if LogfireNameChecker.check_source(path.read_text(encoding="utf-8"))
        ]

        assert flagged == ["bad.py"]
