"""No comment of any kind in the scanned trees.

AGENTS.md bans comments outright, suppression comments included
(`# noqa`, `# type: ignore`, `# ty: ignore[...]`, `# pyrefly: ignore`),
so there is no allowlist. ty has no setting that stops it honouring
`# ty: ignore`, so this test is what closes that hole. Stdlib tokenize
yields only real comment tokens, so a `#` inside a string never counts.
"""

import io
import tokenize
from pathlib import Path

import pytest

from tests.lint.conftest import (
    REPO_ROOT,
    FakeRepo,
    Violation,
    fail_on_violations,
    python_files,
    python_sources,
)

SCANNED_TREES = ("src", "tests", "tools")
"""The trees scanned for comments; widen by adding a tree name."""


class CommentScan:
    """Line numbers of every comment token in one Python source."""

    @staticmethod
    def comment_lines(source: str) -> list[Violation]:
        tokens = tokenize.generate_tokens(io.StringIO(source).readline)
        return [
            (token.start[0], "COMMENT", token.string)
            for token in tokens
            if token.type == tokenize.COMMENT
        ]


_PYTHON_FILES = python_files(*SCANNED_TREES)


def test_python_files_resolved() -> None:
    assert REPO_ROOT / "src" / "mcp_harness" / "contract" / "tasks.py" in _PYTHON_FILES


@pytest.mark.parametrize(
    "path",
    _PYTHON_FILES,
    ids=[str(p.relative_to(REPO_ROOT)) for p in _PYTHON_FILES],
)
def test_python_file_has_no_comments(path: Path) -> None:
    fail_on_violations(
        path,
        CommentScan.comment_lines(path.read_text(encoding="utf-8")),
        heading="Comments in {rel}:",
        remedy="Delete the comment; a why the code cannot express goes in a docstring.",
    )


class TestCommentScan:
    def test_flags_line_and_trailing_comments_but_not_strings(self) -> None:
        source = 'x = "# not a comment"\n# comment\ny = 2  # trailing\n'
        assert [line for line, _, _ in CommentScan.comment_lines(source)] == [2, 3]

    def test_flags_suppression_comments(self) -> None:
        source = "x = 1  # type: ignore[assignment]\ny = 2  # ty: ignore[x]\n"
        assert CommentScan.comment_lines(source) == [
            (1, "COMMENT", "# type: ignore[assignment]"),
            (2, "COMMENT", "# ty: ignore[x]"),
        ]

    def test_scan_of_a_fake_tree_finds_the_commented_file(self, repo: FakeRepo) -> None:
        repo.write("src/clean.py", "x = 1\n")
        repo.write("src/dirty.py", "x = 1  # why\n")

        flagged = [
            path.name
            for path in python_sources(repo.root / "src")
            if CommentScan.comment_lines(path.read_text(encoding="utf-8"))
        ]

        assert flagged == ["dirty.py"]

    def test_failure_reports_the_comment(self) -> None:
        with pytest.raises(pytest.fail.Exception, match=r"x\.py:2: \[COMMENT\] # no"):
            fail_on_violations(
                REPO_ROOT / "x.py",
                CommentScan.comment_lines("a = 1\nb = 2  # no\n"),
                heading="Comments in {rel}:",
                remedy="Delete it.",
            )
