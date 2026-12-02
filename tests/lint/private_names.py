"""Find tests that reach a private name of `mcp_harness`.

Rule: no test module imports a private name from `mcp_harness` (an import
path with a segment that starts with a single `_`), reads, writes or calls a
private attribute of an object that is not `self` or `cls`, or hands a private
name to `getattr`, `setattr`, `delattr`, `hasattr` or to a dotted
`mcp_harness...` string target such as `mocker.patch`. Dunder names
(`__main__`, `__name__`) are not private: an entry point is public.

Limit of an AST scan: it has no types, so a private attribute is flagged by
its name, whatever the object. A test class or helper reads its own private
attribute through `self` or `cls`; anywhere else a private attribute is a
finding. A private name reached through an alias of a getter, through a name
built at run time or through `vars()` is not found. A private name of the
tests' own modules is not a finding when it is imported from `tests`.

Enforced on the real repo by `test_real_repo_reaches_no_private_name` in
`tests/lint/test_private_names.py` (`uv run pytest tests/lint --no-cov`).
"""

import ast
from pathlib import Path
from typing import NamedTuple

from tests.lint.interface_scan import python_sources

PACKAGE = "mcp_harness"
OWNERS = frozenset({"self", "cls"})
REFLECTION = frozenset({"getattr", "setattr", "delattr", "hasattr"})


class Reach(NamedTuple):
    """One place where a test touches a private name."""

    path: Path
    lineno: int
    name: str

    def render(self) -> str:
        return f"{self.path.as_posix()}:{self.lineno} reaches private name {self.name}"


def is_private(name: str) -> bool:
    return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))


def private_segments(dotted: str) -> list[str]:
    return [part for part in dotted.split(".") if is_private(part)][:1]


def reaches(source: str) -> list[tuple[int, str]]:
    """The (line, private name) pairs a test module source touches."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(ast.parse(source)):
        found.extend(_node_reaches(node))
    return sorted(found)


def _node_reaches(node: ast.AST) -> list[tuple[int, str]]:
    if isinstance(node, ast.ImportFrom):
        return _from_import(node)
    if isinstance(node, ast.Import):
        return _import(node)
    if isinstance(node, ast.Attribute):
        return _attribute(node)
    if isinstance(node, ast.Call):
        return _call(node)
    return []


def _import(node: ast.Import) -> list[tuple[int, str]]:
    return [
        (node.lineno, private)
        for alias in node.names
        if alias.name.split(".")[0] == PACKAGE
        for private in private_segments(alias.name)
    ]


def _from_import(node: ast.ImportFrom) -> list[tuple[int, str]]:
    module = node.module or ""
    if module.split(".")[0] != PACKAGE:
        return []
    module_private = private_segments(module)
    if module_private:
        return [(node.lineno, module_private[0])]
    return [(node.lineno, alias.name) for alias in node.names if is_private(alias.name)]


def _attribute(node: ast.Attribute) -> list[tuple[int, str]]:
    if not is_private(node.attr):
        return []
    if isinstance(node.value, ast.Name) and node.value.id in OWNERS:
        return []
    return [(node.lineno, node.attr)]


def _call(node: ast.Call) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    if isinstance(node.func, ast.Name) and node.func.id in REFLECTION:
        found.extend(_reflected(node))
    found.extend(_string_target(node))
    return found


def _reflected(node: ast.Call) -> list[tuple[int, str]]:
    if len(node.args) < 2:
        return []
    attribute = node.args[1]
    if (
        isinstance(attribute, ast.Constant)
        and isinstance(attribute.value, str)
        and is_private(attribute.value)
    ):
        return [(node.lineno, attribute.value)]
    return []


def _string_target(node: ast.Call) -> list[tuple[int, str]]:
    arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
    return [
        (node.lineno, private)
        for arg in arguments
        if isinstance(arg, ast.Constant)
        and isinstance(arg.value, str)
        and arg.value.split(".")[0] == PACKAGE
        for private in private_segments(arg.value)
    ]


def scan(repo_root: Path) -> list[Reach]:
    """Every private-name reach of the test modules below `tests/`, except the
    lint gates themselves."""
    tests = repo_root / "tests"
    lint = tests / "lint"
    return [
        Reach(path.relative_to(repo_root), lineno, name)
        for path in python_sources(tests)
        if lint not in path.parents
        for lineno, name in reaches(path.read_text(encoding="utf-8"))
    ]
