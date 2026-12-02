"""Regression guard: no type checker flags `object`, since it is a legitimate
builtin, but this repo treats it as a laundering point for `Any` and bans it
except at the audited sites below.

- **STRICT001:** `object` used in a parameter annotation, a return
  annotation, a variable annotation, or the first argument of `cast()`,
  including nested inside a subscript (`dict[str, object]`) and inside a
  string forward reference (parsed via ``ast.parse(..., mode="eval")``).

`object` in a base-class list, an `isinstance` call, or a docstring is never
flagged: those are not annotations.

Allowlist entries are anchored on file plus a stable source-line marker, not
a bare line number, since line numbers rot on the next edit.
"""

import ast
from pathlib import Path
from typing import NamedTuple, final, override

import pytest

from tests.lint.conftest import REPO_ROOT, python_files

SCANNED_TREES = ("src",)
"""The trees scanned for `object` annotations; widen by adding a tree name."""


class Allowed(NamedTuple):
    """One audited use of `object`: the source text that marks it, and why."""

    marker: str
    reason: str


_ALLOWLIST: dict[str, tuple[Allowed, ...]] = {
    "src/mcp_harness/contract.py": (
        Allowed(
            "dict[str, object]",
            "dict is invariant: a narrower value type breaks callers typed with it",
        ),
    ),
    "src/mcp_harness/client_agent/agent.py": (
        Allowed(
            "Model[object]",
            "the client type parameter defaults to Any; object keeps it strict",
        ),
        Allowed(
            "result: object",
            "the after_tool_execute hook protocol types the result as Any",
        ),
        Allowed(
            "**_: object",
            "the hook protocol passes keyword arguments this hook ignores",
        ),
        Allowed(
            ") -> object:",
            "the hook protocol returns Any, and the hook hands the result back",
        ),
    ),
    "src/mcp_harness/client_agent/api.py": (
        Allowed(
            "Model[object]",
            "the client type parameter defaults to Any; object keeps it strict",
        ),
    ),
}


@final
class ObjectAnnotationChecker(ast.NodeVisitor):
    """Collect (lineno, source line) for every `object` used as a type."""

    def __init__(self, source_lines: list[str]) -> None:
        super().__init__()
        self._source_lines: list[str] = source_lines
        self.violations: list[tuple[int, str]] = []

    @classmethod
    def check_source(cls, source: str) -> list[tuple[int, str]]:
        checker = cls(source.splitlines())
        checker.visit(ast.parse(source))
        return checker.violations

    def _line(self, lineno: int) -> str:
        if 0 < lineno <= len(self._source_lines):
            return self._source_lines[lineno - 1].strip()
        return ""

    def _flag_if_object(self, node: ast.expr) -> None:
        target: ast.AST = node
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            try:
                target = ast.parse(node.value, mode="eval").body
            except SyntaxError:
                return
        if any(isinstance(n, ast.Name) and n.id == "object" for n in ast.walk(target)):
            self.violations.append((node.lineno, self._line(node.lineno)))

    def _check_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        args = node.args
        all_args = [*args.posonlyargs, *args.args, *args.kwonlyargs]
        all_args.extend(arg for arg in (args.vararg, args.kwarg) if arg is not None)
        annotations = [*(arg.annotation for arg in all_args), node.returns]
        for annotation in annotations:
            if annotation is not None:
                self._flag_if_object(annotation)

    @override
    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._check_function(node)
        self.generic_visit(node)

    @override
    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._check_function(node)
        self.generic_visit(node)

    @override
    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self._flag_if_object(node.annotation)
        annotation = node.annotation
        is_type_alias = (
            isinstance(annotation, ast.Name) and annotation.id == "TypeAlias"
        )
        if is_type_alias and node.value is not None:
            self._flag_if_object(node.value)
        self.generic_visit(node)

    @override
    def visit_TypeAlias(self, node: ast.TypeAlias) -> None:
        self._flag_if_object(node.value)
        self.generic_visit(node)

    @override
    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        is_cast = (isinstance(func, ast.Name) and func.id == "cast") or (
            isinstance(func, ast.Attribute) and func.attr == "cast"
        )
        if is_cast and node.args:
            self._flag_if_object(node.args[0])
        self.generic_visit(node)


_SOURCE_FILES = python_files(*SCANNED_TREES)


def test_source_files_resolved() -> None:
    assert REPO_ROOT / "src" / "mcp_harness" / "contract.py" in _SOURCE_FILES


def _unallowed_violations(
    violations: list[tuple[int, str]], allowed: tuple[Allowed, ...]
) -> list[tuple[int, str]]:
    unallowed = [
        (lineno, line)
        for lineno, line in violations
        if not any(entry.marker in line for entry in allowed)
    ]
    return sorted(set(unallowed))


@pytest.mark.parametrize(
    "path",
    _SOURCE_FILES,
    ids=[str(p.relative_to(REPO_ROOT)) for p in _SOURCE_FILES],
)
def test_no_bare_object_annotations(path: Path) -> None:
    rel = path.relative_to(REPO_ROOT).as_posix()
    allowed = _ALLOWLIST.get(rel, ())
    violations = ObjectAnnotationChecker.check_source(path.read_text(encoding="utf-8"))
    unallowed = _unallowed_violations(violations, allowed)
    if not unallowed:
        return
    details = "\n".join(f"  {rel}:{lineno}: {line}" for lineno, line in unallowed)
    pytest.fail(
        "\n".join(
            [
                f"STRICT001: bare `object` annotation in {rel}:",
                details,
                "Add an explicit type instead, or add a reasoned allowlist entry.",
            ]
        )
    )


@pytest.mark.parametrize(
    ("rel", "marker"),
    [(rel, entry.marker) for rel, entries in _ALLOWLIST.items() for entry in entries],
    ids=[
        f"{rel}:{entry.marker}"
        for rel, entries in _ALLOWLIST.items()
        for entry in entries
    ],
)
def test_allowlist_marker_still_present(rel: str, marker: str) -> None:
    source = (REPO_ROOT / rel).read_text(encoding="utf-8")
    violations = ObjectAnnotationChecker.check_source(source)
    assert any(marker in line for _, line in violations), (
        f"allowlist marker {marker!r} not found in {rel} — remove the stale entry"
    )


def test_unallowed_violations_dedupes_same_line() -> None:
    source = "def smuggled(value: dict[str, object]) -> object: ...\n"
    violations = ObjectAnnotationChecker.check_source(source)
    assert len(violations) == 2

    unallowed = _unallowed_violations(violations, allowed=())

    assert len(unallowed) == 1


class TestObjectAnnotationChecker:
    def test_flags_parameter_annotation(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            "def f(x: object) -> None: ...\n"
        )
        assert violations

    def test_flags_return_annotation(self) -> None:
        violations = ObjectAnnotationChecker.check_source("def f() -> object: ...\n")
        assert violations

    def test_flags_async_function(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            "async def f(x: object) -> None: ...\n"
        )
        assert violations

    def test_flags_variable_annotation(self) -> None:
        violations = ObjectAnnotationChecker.check_source("x: object = None\n")
        assert violations

    @pytest.mark.parametrize(
        "source",
        [
            "def f(x: dict[str, object]) -> None: ...\n",
            "def f(x: list[object]) -> None: ...\n",
            "def f(x: tuple[object, ...]) -> None: ...\n",
        ],
    )
    def test_flags_nested_subscript(self, source: str) -> None:
        assert ObjectAnnotationChecker.check_source(source), source

    def test_flags_vararg_annotation(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            "def f(*args: object) -> None: ...\n"
        )
        assert violations

    def test_flags_kwarg_annotation(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            "def f(**kwargs: object) -> None: ...\n"
        )
        assert violations

    def test_flags_coroutine_double_object(self) -> None:
        source = "def f(c: Coroutine[object, object, None]) -> None: ...\n"
        violations = ObjectAnnotationChecker.check_source(source)
        assert len(violations) == 1
        assert "Coroutine[object, object, None]" in violations[0][1]

    def test_flags_cast_first_argument(self) -> None:
        source = 'from typing import cast\nx = cast("object", 1)\n'
        violations = ObjectAnnotationChecker.check_source(source)
        assert violations

    def test_flags_forward_reference_string(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            'def f(x: "object") -> None: ...\n'
        )
        assert violations

    def test_ignores_base_class_list(self) -> None:
        assert (
            ObjectAnnotationChecker.check_source("class Foo(object):\n    pass\n") == []
        )

    def test_ignores_isinstance_call(self) -> None:
        assert (
            ObjectAnnotationChecker.check_source(
                "def f(x):\n    return isinstance(x, object)\n"
            )
            == []
        )

    def test_ignores_docstring(self) -> None:
        assert (
            ObjectAnnotationChecker.check_source(
                'def f():\n    """talks about object."""\n'
            )
            == []
        )

    def test_ignores_non_object_type(self) -> None:
        assert ObjectAnnotationChecker.check_source("def f(x: int) -> str: ...\n") == []

    def test_ignores_cast_to_named_type(self) -> None:
        source = 'from typing import cast\nx = cast("FastAPI", 1)\n'
        assert ObjectAnnotationChecker.check_source(source) == []

    def test_flags_type_alias_statement(self) -> None:
        violations = ObjectAnnotationChecker.check_source(
            "type Sneaky = dict[str, object]\n"
        )
        assert violations

    def test_flags_typing_typealias_value(self) -> None:
        source = "from typing import TypeAlias\nSneakier: TypeAlias = list[object]\n"
        violations = ObjectAnnotationChecker.check_source(source)
        assert violations

    def test_ignores_legitimate_type_alias_statement(self) -> None:
        assert ObjectAnnotationChecker.check_source("type Json = JsonValue\n") == []

    def test_ignores_legitimate_type_alias_of_alias(self) -> None:
        assert (
            ObjectAnnotationChecker.check_source("type Document = dict[str, Json]\n")
            == []
        )

    def test_allowlist_entry_exempts_only_its_marker(self) -> None:
        source = "def f(a: object, b: dict[str, object]) -> None: ...\n"
        violations = ObjectAnnotationChecker.check_source(source)

        unallowed = _unallowed_violations(violations, (Allowed("dict[str", "why"),))

        assert unallowed == []

    def test_allowlist_marker_does_not_exempt_other_lines(self) -> None:
        source = "x: dict[str, object] = {}\ny: object = 1\n"
        violations = ObjectAnnotationChecker.check_source(source)

        unallowed = _unallowed_violations(violations, (Allowed("dict[str", "why"),))

        assert unallowed == [(2, "y: object = 1")]

    def test_every_allowlist_entry_gives_a_reason(self) -> None:
        reasons = [entry.reason for entries in _ALLOWLIST.values() for entry in entries]

        assert all(reasons)

    def test_unallowed_object_in_a_written_file_is_reported(
        self, tmp_path: Path
    ) -> None:
        fake = tmp_path / "bad.py"
        _ = fake.write_text("def f(x: object) -> None: ...\n", encoding="utf-8")

        violations = ObjectAnnotationChecker.check_source(fake.read_text("utf-8"))

        assert _unallowed_violations(violations, ()) == [
            (1, "def f(x: object) -> None: ...")
        ]
