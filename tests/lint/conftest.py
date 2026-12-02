"""Shared fixtures for lint tests."""

import ast
from pathlib import Path
from typing import final

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

type Violation = tuple[int, str, str]


def python_sources(directory: Path) -> list[Path]:
    """The `.py` files under `directory`, sorted, without tool output.

    A file below a directory whose name starts with `.` (`.mypy_cache`), ends
    with `.egg-info`, or is `__pycache__` is not a source file; every lint gate
    that walks a tree lists it through this function.
    """
    return sorted(
        path
        for path in directory.rglob("*.py")
        if not any(
            part.startswith(".") or part.endswith(".egg-info") or part == "__pycache__"
            for part in path.relative_to(directory).parent.parts
        )
    )


def guide_files(root: Path) -> list[Path]:
    """Every `AGENTS.md` guide of the repo at `root`: the root one, then
    those under `src` and `tests`."""
    return [
        root / "AGENTS.md",
        *sorted((root / "src").rglob("AGENTS.md")),
        *sorted((root / "tests").rglob("AGENTS.md")),
    ]


def python_files(*trees: str) -> list[Path]:
    """The source files (`python_sources`) under the named `REPO_ROOT` trees."""
    return sorted(path for tree in trees for path in python_sources(REPO_ROOT / tree))


class ViolationChecker(ast.NodeVisitor):
    """Base for AST checkers that collect (lineno, code, detail) violations."""

    def __init__(self) -> None:
        """Start with an empty violation list."""
        super().__init__()
        self.violations: list[Violation] = []

    @classmethod
    def check_source(cls, source: str) -> list[Violation]:
        checker = cls()
        checker.visit(ast.parse(source))
        return checker.violations


LOGFIRE_OPENERS = frozenset(
    {
        "span",
        "trace",
        "debug",
        "info",
        "notice",
        "warning",
        "error",
        "fatal",
        "exception",
    }
)


def is_logfire_opener(call: ast.Call) -> bool:
    """Whether `call` is `logfire.<opener>(...)`, which opens a span or log record."""
    func = call.func
    return (
        isinstance(func, ast.Attribute)
        and isinstance(func.value, ast.Name)
        and func.value.id == "logfire"
        and func.attr in LOGFIRE_OPENERS
    )


def fail_on_violations(
    path: Path,
    violations: list[Violation],
    *,
    heading: str,
    remedy: str,
) -> None:
    """Fail with a `path:lineno: [code] detail` report, one line per violation.

    `heading` may contain a `{rel}` placeholder for `path` relative to
    `REPO_ROOT`.
    """
    if not violations:
        return
    rel = path.relative_to(REPO_ROOT)
    details = "\n".join(
        f"  {rel}:{lineno}: [{code}] {detail}" for lineno, code, detail in violations
    )
    pytest.fail(f"{heading.format(rel=rel)}\n{details}\n{remedy}")


@final
class FakeRepo:
    """A throwaway repo tree the lint checkers scan instead of the real one."""

    def __init__(self, root: Path) -> None:
        """Root the fake repo at `root`."""
        self.root = root

    def write(self, rel: str, source: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(source, encoding="utf-8")


@pytest.fixture(autouse=False)
def repo(tmp_path: Path) -> FakeRepo:
    return FakeRepo(tmp_path)
