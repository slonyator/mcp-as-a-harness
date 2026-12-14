"""Regression guard: every function of `src/mcp_harness` lives in a class.

- **CLASS001:** a `def` or `async def` at module level of a source file,
  including one wrapped in a decorator or placed inside a module-level
  `if`, `try`, `with`, `for`, `while` or `match` block.

Functions nested in a method or in another function, and methods, are never
flagged.

Allowlist entries are anchored on file plus the `def <name>` source text, not
a line number, since line numbers rot on the next edit. An entry that matches
no function of its file is stale and fails the gate.
"""

import ast
from collections.abc import Mapping
from pathlib import Path
from typing import NamedTuple, override

import pytest

from tests.lint.conftest import (
    REPO_ROOT,
    Violation,
    ViolationChecker,
    fail_on_violations,
    python_files,
)

SCANNED_TREES = ("src/mcp_harness",)
"""The trees scanned for module-level functions; widen by adding a tree name."""

_PENDING = "pending: moves into a class"


class Allowed(NamedTuple):
    """One audited module-level function: the `def` text that marks it, and why."""

    marker: str
    reason: str


_ALLOWLIST: dict[str, tuple[Allowed, ...]] = {
    "src/mcp_harness/telemetry.py": (
        Allowed("def configure", _PENDING),
        Allowed("def flush", _PENDING),
        Allowed("def _starts", _PENDING),
        Allowed("def _ends", _PENDING),
    ),
    "src/mcp_harness/contract/tasks.py": (
        Allowed("def subscribe", _PENDING),
        Allowed("def process_task_arguments", _PENDING),
        Allowed("def fail_task_arguments", _PENDING),
        Allowed("def complete_task_arguments", _PENDING),
        Allowed("def task_created_from", _PENDING),
        Allowed("def skill_instructions", _PENDING),
    ),
    "src/mcp_harness/server_agent/__main__.py": (
        Allowed("def main", _PENDING),
        Allowed("def _listen", _PENDING),
        Allowed("def _cancel_listener", _PENDING),
        Allowed("def _listen_session", _PENDING),
    ),
    "src/mcp_harness/contract/upstream/tasks.py": (
        Allowed("def call_tool_task", _PENDING),
    ),
    "src/mcp_harness/client/tasks.py": (Allowed("def _connected", _PENDING),),
    "src/mcp_harness/client/gateway.py": (
        Allowed("def _status_of", _PENDING),
        Allowed("def _forgot", _PENDING),
        Allowed("def _not_found", _PENDING),
    ),
    "src/mcp_harness/contract/connection.py": (
        Allowed("def _closed", _PENDING),
        Allowed("def _timed_out", _PENDING),
        Allowed("def _error_response", _PENDING),
        Allowed("def _not_found_response", _PENDING),
        Allowed("def is_loss", _PENDING),
    ),
    "src/mcp_harness/mcp_server/server.py": (
        Allowed("def _not_waiting", _PENDING),
        Allowed("def _add_process_task", _PENDING),
        Allowed("def _add_hand_back_tools", _PENDING),
        Allowed("def create_server", _PENDING),
    ),
    "src/mcp_harness/client/__main__.py": (Allowed("def main", _PENDING),),
    "src/mcp_harness/mcp_server/__main__.py": (
        Allowed("def read_result_timeout", _PENDING),
        Allowed("def _drain_on_lifespan", _PENDING),
        Allowed("def main", _PENDING),
    ),
}


class ModuleFunctionChecker(ViolationChecker):
    """Collect (lineno, code, `def <name>`) for every module-level function."""

    @override
    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self.violations.append((node.lineno, "CLASS001", f"def {node.name}"))

    @override
    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self.violations.append((node.lineno, "CLASS001", f"def {node.name}"))

    @override
    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        return


_SOURCE_FILES = python_files(*SCANNED_TREES)


def unallowed_violations(
    violations: list[Violation], allowed: tuple[Allowed, ...]
) -> list[Violation]:
    markers = {entry.marker for entry in allowed}
    return [violation for violation in violations if violation[2] not in markers]


def stale_entries(
    allowlist: Mapping[str, tuple[Allowed, ...]], sources: Mapping[str, str]
) -> list[str]:
    stale: list[str] = []
    for rel, entries in allowlist.items():
        found = {
            detail
            for _, _, detail in ModuleFunctionChecker.check_source(sources.get(rel, ""))
        }
        stale.extend(
            f"{rel}: {entry.marker!r}" for entry in entries if entry.marker not in found
        )
    return stale


def test_source_files_resolved() -> None:
    assert REPO_ROOT / "src" / "mcp_harness" / "contract" / "tasks.py" in _SOURCE_FILES


@pytest.mark.parametrize(
    "path",
    _SOURCE_FILES,
    ids=[str(p.relative_to(REPO_ROOT)) for p in _SOURCE_FILES],
)
def test_no_module_level_functions(path: Path) -> None:
    rel = path.relative_to(REPO_ROOT).as_posix()
    violations = ModuleFunctionChecker.check_source(path.read_text(encoding="utf-8"))
    fail_on_violations(
        path,
        unallowed_violations(violations, _ALLOWLIST.get(rel, ())),
        heading="CLASS001: module-level function in {rel}:",
        remedy="Move the function into a class, or add a reasoned allowlist entry.",
    )


def test_allowlist_has_no_stale_entries() -> None:
    sources = {rel: (REPO_ROOT / rel).read_text(encoding="utf-8") for rel in _ALLOWLIST}

    stale = stale_entries(_ALLOWLIST, sources)

    assert not stale, f"Remove the stale allowlist entries: {stale}"


class TestModuleFunctionChecker:
    def test_flags_function(self) -> None:
        assert ModuleFunctionChecker.check_source("def f() -> None: ...\n") == [
            (1, "CLASS001", "def f")
        ]

    def test_flags_async_function(self) -> None:
        assert ModuleFunctionChecker.check_source("async def g() -> None: ...\n") == [
            (1, "CLASS001", "def g")
        ]

    def test_flags_decorated_function(self) -> None:
        source = "@decorate\ndef f() -> None: ...\n"
        assert [v[2] for v in ModuleFunctionChecker.check_source(source)] == ["def f"]

    @pytest.mark.parametrize(
        "source",
        [
            "if True:\n    def f() -> None: ...\n",
            "try:\n    pass\nexcept Exception:\n    def f() -> None: ...\n",
            "with open('x'):\n    def f() -> None: ...\n",
            "for _ in []:\n    def f() -> None: ...\n",
            "while False:\n    def f() -> None: ...\n",
            "match 1:\n    case _:\n        def f() -> None: ...\n",
        ],
    )
    def test_flags_function_in_module_level_block(self, source: str) -> None:
        assert [v[2] for v in ModuleFunctionChecker.check_source(source)] == ["def f"]

    def test_ignores_method(self) -> None:
        source = "class C:\n    def m(self) -> None: ...\n"
        assert ModuleFunctionChecker.check_source(source) == []

    def test_ignores_function_in_class_level_block(self) -> None:
        source = "class C:\n    if True:\n        def m(self) -> None: ...\n"
        assert ModuleFunctionChecker.check_source(source) == []

    def test_flags_only_the_outer_of_nested_functions(self) -> None:
        source = "def outer() -> None:\n    def inner() -> None: ...\n"
        assert [v[2] for v in ModuleFunctionChecker.check_source(source)] == [
            "def outer"
        ]

    def test_ignores_function_nested_in_method(self) -> None:
        source = "class C:\n    def m(self) -> None:\n        def inner(): ...\n"
        assert ModuleFunctionChecker.check_source(source) == []

    def test_allowlist_entry_exempts_only_its_function(self) -> None:
        violations = ModuleFunctionChecker.check_source(
            "def _listen(): ...\ndef _listen_session(): ...\n"
        )

        unallowed = unallowed_violations(violations, (Allowed("def _listen", "why"),))

        assert unallowed == [(2, "CLASS001", "def _listen_session")]

    def test_entry_matching_no_function_is_stale(self) -> None:
        allowlist = {"a.py": (Allowed("def gone", "why"), Allowed("def kept", "why"))}

        stale = stale_entries(allowlist, {"a.py": "def kept(): ...\n"})

        assert stale == ["a.py: 'def gone'"]

    def test_entry_for_a_file_without_functions_is_stale(self) -> None:
        allowlist = {"a.py": (Allowed("def f", "why"),)}

        assert stale_entries(allowlist, {"a.py": "class C: ...\n"}) == ["a.py: 'def f'"]

    def test_every_allowlist_entry_gives_a_reason(self) -> None:
        reasons = [entry.reason for entries in _ALLOWLIST.values() for entry in entries]

        assert all(reasons)
