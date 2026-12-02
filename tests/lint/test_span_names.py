"""Every span name `src` opens is asserted somewhere in `tests`.

`src` opens a span or a log record by calling `logfire.span(...)` or one of the
`logfire` level functions (`info`, `warning`, `exception`, ...) with the name
as its first argument; Logfire files a log record under its message template
like a span. The scan reads names written as string literals, so a name built
at run time is not seen.

A test asserts a name by writing it as a string literal, usually as the
argument of a helper such as `logs(...)`, `wait_for_logs(...)` or
`server_span(...)`, or as a module constant it passes on. Every test file is
scanned, so moving a test file never hides an assertion. `tests/lint` is left
out because its own fake sources must not count.
"""

import ast
from collections.abc import Iterable
from pathlib import Path

from tests.lint.conftest import REPO_ROOT, FakeRepo, python_files, python_sources

OPENER_OWNER = "logfire"
OPENER_NAMES = frozenset(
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
LINT_TESTS = REPO_ROOT / "tests" / "lint"


class SpanNames:
    """The span names `src` opens and the string literals `tests` writes."""

    @staticmethod
    def opened(sources: Iterable[str]) -> set[str]:
        return {
            call.args[0].value
            for source in sources
            for call in ast.walk(ast.parse(source))
            if isinstance(call, ast.Call)
            and SpanNames.is_opener(call)
            and call.args
            and isinstance(call.args[0], ast.Constant)
            and isinstance(call.args[0].value, str)
        }

    @staticmethod
    def is_opener(call: ast.Call) -> bool:
        func = call.func
        return (
            isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and func.value.id == OPENER_OWNER
            and func.attr in OPENER_NAMES
        )

    @staticmethod
    def literals(sources: Iterable[str]) -> set[str]:
        """The string literals of `sources`, docstrings excluded."""
        found: set[str] = set()
        for source in sources:
            tree = ast.parse(source)
            docstrings = {
                id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)
            }
            found.update(
                node.value
                for node in ast.walk(tree)
                if isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and id(node) not in docstrings
            )
        return found

    @staticmethod
    def unasserted(src: Iterable[str], tests: Iterable[str]) -> set[str]:
        return SpanNames.opened(src) - SpanNames.literals(tests)

    @staticmethod
    def texts(paths: Iterable[Path]) -> list[str]:
        return [path.read_text(encoding="utf-8") for path in paths]


def _test_files() -> list[Path]:
    return [
        path for path in python_files("tests") if not path.is_relative_to(LINT_TESTS)
    ]


class TestSpanNames:
    def test_every_opened_span_is_asserted_in_a_test(self) -> None:
        missing = SpanNames.unasserted(
            SpanNames.texts(python_files("src")),
            SpanNames.texts(_test_files()),
        )

        assert missing == set()

    def test_the_real_trees_are_scanned(self) -> None:
        opened = SpanNames.opened(SpanNames.texts(python_files("src")))

        assert "agent run {task_id}" in opened
        assert LINT_TESTS / "test_span_names.py" not in _test_files()

    def test_a_span_no_test_asserts_is_reported(self) -> None:
        src = [
            "logfire.span('a.b')\nlogfire.info('c.d {x}', x=1)\n",
            "logfire.exception('e.f')\nother.info('not.a.span')\nlogfire.info(n)\n",
        ]
        tests = ["logs(capfire, 'a.b')"]

        assert SpanNames.unasserted(src, tests) == {"c.d {x}", "e.f"}

    def test_a_name_in_a_constant_counts_as_asserted(self) -> None:
        src = ["logfire.warning('lost')\n"]
        tests = ["LOST = 'lost'\n"]

        assert SpanNames.unasserted(src, tests) == set()

    def test_a_name_only_in_a_docstring_does_not_count(self) -> None:
        src = ["logfire.warning('lost')\n"]
        tests = ["def test():\n    'lost'\n"]

        assert SpanNames.unasserted(src, tests) == {"lost"}

    def test_a_fake_tree_is_read_from_disk(self, repo: FakeRepo) -> None:
        repo.write("src/a.py", "logfire.info('seen')\nlogfire.info('unseen')\n")
        repo.write("tests/test_a.py", "assert x == 'seen'\n")

        missing = SpanNames.unasserted(
            SpanNames.texts(python_sources(repo.root / "src")),
            SpanNames.texts(python_sources(repo.root / "tests")),
        )

        assert missing == {"unseen"}
