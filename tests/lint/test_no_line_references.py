"""No file reference in an AGENTS.md carries a line number.

A guide names a file by its path, never `src/foo.py:42` or `src/foo.py#L42`,
because line numbers go stale. A bare `:42` (a port, a time) is not a reference.
"""

import re
from pathlib import Path

import pytest

from tests.lint.conftest import (
    REPO_ROOT,
    FakeRepo,
    Violation,
    fail_on_violations,
    guide_files,
)

_EXTENSIONS = frozenset(
    {
        "py",
        "pyi",
        "toml",
        "yaml",
        "yml",
        "md",
        "json",
        "cfg",
        "ini",
        "txt",
        "sh",
        "lock",
    }
)
_EXTENSIONLESS_NAMES = frozenset({"Makefile", "Dockerfile", "Justfile"})
_EXTENSION_ALTERNATION = "|".join(sorted(_EXTENSIONS, key=len, reverse=True))
_NAME_ALTERNATION = "|".join(sorted(_EXTENSIONLESS_NAMES))
_LINE_REFERENCE = re.compile(
    rf"[^\s`'\"(\[\]*<>][^\s`'\"()\[\]*<>]*\.(?:{_EXTENSION_ALTERNATION})(?::L?|#L)\d+\b|\b(?:{_NAME_ALTERNATION}):\d+"
)


class LineReferenceScan:
    """File references followed by a line number in one guide."""

    @staticmethod
    def line_references(text: str) -> list[Violation]:
        return [
            (number, "LINE-REFERENCE", match.group())
            for number, line in enumerate(text.splitlines(), start=1)
            for match in _LINE_REFERENCE.finditer(line)
        ]


_AGENTS_FILES = guide_files(REPO_ROOT)


def test_agents_files_resolved() -> None:
    assert REPO_ROOT / "AGENTS.md" in _AGENTS_FILES


@pytest.mark.parametrize(
    "path",
    _AGENTS_FILES,
    ids=[str(p.relative_to(REPO_ROOT)) for p in _AGENTS_FILES],
)
def test_agents_file_has_no_line_references(path: Path) -> None:
    fail_on_violations(
        path,
        LineReferenceScan.line_references(path.read_text(encoding="utf-8")),
        heading="Line numbers in {rel}:",
        remedy="Cite the file path without a line number.",
    )


class TestLineReferenceScan:
    @pytest.mark.parametrize(
        "reference",
        [
            "src/foo.py:42",
            "src/foo.py#L7",
            "src/foo.py:L42",
            "src/api/AGENTS.md:12",
            "pyproject.toml:299",
            "Makefile:42",
            "src/foo.pyi:7",
            "Dockerfile:12",
        ],
    )
    def test_flags_line_references(self, reference: str) -> None:
        found = LineReferenceScan.line_references(f"See `{reference}` here.\n")

        assert found == [(1, "LINE-REFERENCE", reference)]

    @pytest.mark.parametrize(
        "text",
        [
            "http://host:9001/x",
            "port 9001",
            "03:00 UTC",
            "Python 3.14.0",
            "see src/foo.py alone",
            "http://mcp.example.com:8000/mcp",
            "mcp.svc:9000",
            "v1.2:3",
            "_src/foo.py:42_",
        ],
    )
    def test_ignores_non_references(self, text: str) -> None:
        assert LineReferenceScan.line_references(f"{text}\n") == []

    @pytest.mark.parametrize(
        ("text", "detail"),
        [
            ("src/same_request_check.py:12", "src/same_request_check.py:12"),
            ("src/_paused_run.py#L7", "src/_paused_run.py#L7"),
            ("*src/foo.py:42*", "src/foo.py:42"),
            ("_paused_run.py#L7", "_paused_run.py#L7"),
            ("__init__.py:12", "__init__.py:12"),
            ("<src/foo.py:42>", "src/foo.py:42"),
        ],
    )
    def test_detail_is_the_whole_path(self, text: str, detail: str) -> None:
        found = LineReferenceScan.line_references(f"{text}\n")

        assert found == [(1, "LINE-REFERENCE", detail)]

    def test_detail_excludes_markdown_punctuation(self) -> None:
        found = LineReferenceScan.line_references("[src/foo.py:42]\n")

        assert found == [(1, "LINE-REFERENCE", "src/foo.py:42")]

    def test_scan_of_a_fake_repo_finds_the_guide_with_a_reference(
        self, repo: FakeRepo
    ) -> None:
        repo.write("AGENTS.md", "Clean guide.\n")
        repo.write("src/AGENTS.md", "See `src/a.py:3`.\n")
        repo.write("tests/AGENTS.md", "See tests/b.py.\n")

        flagged = [
            path.relative_to(repo.root).as_posix()
            for path in guide_files(repo.root)
            if LineReferenceScan.line_references(path.read_text(encoding="utf-8"))
        ]

        assert flagged == ["src/AGENTS.md"]
