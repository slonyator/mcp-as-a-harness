"""The rename tool changes every import site of a symbol or module."""

import asyncio
import sys
from pathlib import Path
from typing import Final

import pytest

TOOL: Final = Path(__file__).resolve().parents[2] / "tools" / "rename.py"
TIMEOUT_SECONDS: Final = 60


async def rename(root: Path, what: str, new_name: str) -> tuple[int, str]:
    """Run the rename tool in a process; return its exit code and stderr."""
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(TOOL),
        what,
        new_name,
        "--root",
        str(root),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    async with asyncio.timeout(TIMEOUT_SECONDS):
        _, stderr = await process.communicate()
    return process.returncode or 0, stderr.decode()


def make_package(root: Path) -> None:
    """Write a tiny package with a user in src and a user in tests."""
    package = root / "src" / "pkg"
    package.mkdir(parents=True)
    _ = (package / "__init__.py").write_text("")
    _ = (package / "tasks.py").write_text("class Agent:\n    pass\n")
    _ = (package / "use.py").write_text(
        "from pkg.tasks import Agent\n\nvalue = Agent()\n"
    )
    tests = root / "tests"
    tests.mkdir()
    _ = (tests / "test_use.py").write_text(
        "from pkg import tasks\n\nvalue = tasks.Agent()\n"
    )


MOD_SOURCE: Final = """class Thing:
    def go(self) -> int:
        return 1


def func() -> int:
    return 2
"""
TEST_SOURCE: Final = """from pkg import mod


def test_it(monkeypatch):
    monkeypatch.setattr("pkg.mod.func", lambda: 3)
    assert mod.func()
"""


def make_attribute_package(root: Path) -> None:
    """Write a package whose callers go through the module attribute."""
    package = root / "src" / "pkg"
    package.mkdir(parents=True)
    _ = (package / "__init__.py").write_text("")
    _ = (package / "mod.py").write_text(MOD_SOURCE)
    _ = (package / "main.py").write_text(
        "from pkg import mod\n\nvalue = mod.func()\nother = mod.Thing().go()\n"
    )
    tests = root / "tests"
    tests.mkdir()
    _ = (tests / "__init__.py").write_text("")
    _ = (tests / "test_main.py").write_text(TEST_SOURCE)


class TestRenameTool:
    @pytest.mark.asyncio
    async def test_function_rename_follows_module_attribute_calls(
        self, tmp_path: Path
    ) -> None:
        make_attribute_package(tmp_path)

        code, stderr = await rename(tmp_path, "src/pkg/mod.py:func", "run")

        main = (tmp_path / "src/pkg/main.py").read_text()
        test = (tmp_path / "tests/test_main.py").read_text()
        assert code == 0, stderr
        assert "mod.run()" in main
        assert "mod.run()" in test
        assert '"pkg.mod.run"' in test

    @pytest.mark.asyncio
    async def test_class_rename_follows_module_attribute_calls(
        self, tmp_path: Path
    ) -> None:
        make_attribute_package(tmp_path)

        code, stderr = await rename(tmp_path, "src/pkg/mod.py:Thing", "Widget")

        assert code == 0, stderr
        assert "mod.Widget().go()" in (tmp_path / "src/pkg/main.py").read_text()

    @pytest.mark.asyncio
    async def test_symbol_rename_changes_every_import_site(
        self, tmp_path: Path
    ) -> None:
        make_package(tmp_path)

        code, stderr = await rename(tmp_path, "src/pkg/tasks.py:Agent", "TaskAgent")

        use = (tmp_path / "src/pkg/use.py").read_text()
        assert code == 0, stderr
        assert "class TaskAgent" in (tmp_path / "src/pkg/tasks.py").read_text()
        assert "import TaskAgent" in use
        assert "TaskAgent()" in use
        assert "tasks.TaskAgent()" in (tmp_path / "tests/test_use.py").read_text()

    @pytest.mark.asyncio
    async def test_module_rename_moves_file_and_imports(self, tmp_path: Path) -> None:
        make_package(tmp_path)

        code, stderr = await rename(tmp_path, "src/pkg/tasks.py", "jobs")

        assert code == 0, stderr
        assert (tmp_path / "src/pkg/jobs.py").is_file()
        assert not (tmp_path / "src/pkg/tasks.py").exists()
        assert "from pkg.jobs import Agent" in (tmp_path / "src/pkg/use.py").read_text()
        assert "from pkg import jobs" in (tmp_path / "tests/test_use.py").read_text()

    @pytest.mark.asyncio
    async def test_unknown_symbol_fails(self, tmp_path: Path) -> None:
        make_package(tmp_path)

        code, stderr = await rename(tmp_path, "src/pkg/tasks.py:Nope", "X")

        assert code != 0
        assert "not found" in stderr
