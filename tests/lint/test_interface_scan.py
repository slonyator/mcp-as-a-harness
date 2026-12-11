"""Tests for the interface scan behind the one-test-class-per-interface-name gate."""

from pathlib import Path

import pytest

from tests.lint.conftest import REPO_ROOT, FakeRepo
from tests.lint.interface_scan import PACKAGE as PACKAGE_PATH
from tests.lint.interface_scan import InterfaceScan, Name

PACKAGE = "src/mcp_harness"
_NOT_MIRRORED = "is not a mirror test module, conftest.py or __init__.py"

STORE_INIT = (
    '"""Store interface."""\n'
    "\n"
    "from mcp_harness.store.records import Records, load\n"
    "\n"
    '__all__ = ["Records", "load"]\n'
)

STORE_RECORDS = (
    "class Records:\n"
    "    def __init__(self) -> None: ...\n"
    "\n"
    "    def get(self) -> None: ...\n"
    "\n"
    "    def put(self) -> None: ...\n"
    "\n"
    "    def _load(self) -> None: ...\n"
    "\n"
    "\n"
    "class Helper:\n"
    "    def run(self) -> None: ...\n"
    "\n"
    "\n"
    "def load() -> None: ...\n"
    "\n"
    "\n"
    "def unexported() -> None: ...\n"
)


ALIASED_INIT = (
    "from mcp_harness.store.records import Records as Rows\n\n__all__ = ['Rows']\n"
)
ANNOTATED_INIT = (
    "from mcp_harness.store.records import load\n\n__all__: list[str] = ['load']\n"
)


def write_store(repo: FakeRepo) -> None:
    repo.write(f"{PACKAGE}/store/__init__.py", STORE_INIT)
    repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)


class TestInterface:
    @staticmethod
    def qualnames(repo: FakeRepo) -> set[tuple[Path, str]]:
        names = InterfaceScan(repo.root).interface(repo.root / PACKAGE)
        return {(name.module_path, name.qualname) for name in names}

    def test_all_narrows_package_to_exported_names(self, repo: FakeRepo) -> None:
        write_store(repo)

        qualnames = {qualname for _, qualname in self.qualnames(repo)}

        assert "Helper.run" not in qualnames
        assert "unexported" not in qualnames

    def test_module_the_package_exports_nothing_from_contributes_every_public_name(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)
        repo.write(
            f"{PACKAGE}/store/clock.py",
            (
                "def now() -> None: ...\n\n\n"
                "class Ticker:\n    def tick(self) -> None: ...\n"
            ),
        )

        clock = {
            qualname
            for module_path, qualname in self.qualnames(repo)
            if module_path == Path(f"{PACKAGE}/store/clock.py")
        }

        assert clock == {"now", "Ticker.tick"}

    def test_aliased_export_contributes_the_original_class_methods(
        self, repo: FakeRepo
    ) -> None:
        repo.write(
            f"{PACKAGE}/store/__init__.py",
            ALIASED_INIT,
        )
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)

        assert self.qualnames(repo) == {
            (Path(f"{PACKAGE}/store/records.py"), "Records.get"),
            (Path(f"{PACKAGE}/store/records.py"), "Records.put"),
        }

    def test_export_without_an_import_is_an_error(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/store/__init__.py", '__all__ = ["Rows"]\n')

        with pytest.raises(ValueError, match="Rows"):
            _ = self.qualnames(repo)

    def test_export_defined_in_init_is_an_error(self, repo: FakeRepo) -> None:
        repo.write(
            f"{PACKAGE}/store/__init__.py",
            'class Rows: ...\n\n__all__ = ["Rows"]\n',
        )

        with pytest.raises(ValueError, match="Rows"):
            _ = self.qualnames(repo)

    def test_annotated_all_narrows_package_to_exported_names(
        self, repo: FakeRepo
    ) -> None:
        repo.write(
            f"{PACKAGE}/store/__init__.py",
            ANNOTATED_INIT,
        )
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)

        assert self.qualnames(repo) == {(Path(f"{PACKAGE}/store/records.py"), "load")}

    def test_all_skips_a_value_that_is_not_a_list(self, repo: FakeRepo) -> None:
        repo.write(
            f"{PACKAGE}/store/__init__.py",
            (
                "from mcp_harness.store.records import load\n\n"
                "__all__ = names()\n"
                '__all__ = ["load"]\n'
            ),
        )
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)

        assert self.qualnames(repo) == {(Path(f"{PACKAGE}/store/records.py"), "load")}

    def test_exported_class_contributes_each_public_method(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)

        names = InterfaceScan(repo.root).interface(repo.root / PACKAGE)

        assert sorted(names) == [
            Name(Path(f"{PACKAGE}/store/records.py"), "Records.get", 4),
            Name(Path(f"{PACKAGE}/store/records.py"), "Records.put", 6),
            Name(Path(f"{PACKAGE}/store/records.py"), "load", 15),
        ]

    def test_package_without_all_contributes_every_public_name(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/api/__init__.py", '"""Inbound REST API."""\n')
        repo.write(
            f"{PACKAGE}/api/app.py",
            (
                "def create_app() -> None: ...\n\n\n"
                "class Router:\n    def mount(self) -> None: ...\n"
            ),
        )
        repo.write(f"{PACKAGE}/api/routes/runs.py", "def start_run() -> None: ...\n")

        assert self.qualnames(repo) == {
            (Path(f"{PACKAGE}/api/app.py"), "create_app"),
            (Path(f"{PACKAGE}/api/app.py"), "Router.mount"),
            (Path(f"{PACKAGE}/api/routes/runs.py"), "start_run"),
        }

    def test_tool_output_contributes_nothing(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/api/__init__.py", '"""Inbound REST API."""\n')
        repo.write(f"{PACKAGE}/api/app.py", "def create_app() -> None: ...\n")
        repo.write(f"{PACKAGE}/api/.ruff_cache/stub.py", "def leak() -> None: ...\n")

        assert self.qualnames(repo) == {(Path(f"{PACKAGE}/api/app.py"), "create_app")}

    def test_top_level_module_contributes_every_public_name(
        self, repo: FakeRepo
    ) -> None:
        repo.write(
            f"{PACKAGE}/edits.py",
            (
                "def apply_edits() -> None: ...\n\n\n"
                "class Editor:\n    def dispatch(self) -> None: ...\n"
            ),
        )

        assert self.qualnames(repo) == {
            (Path(f"{PACKAGE}/edits.py"), "apply_edits"),
            (Path(f"{PACKAGE}/edits.py"), "Editor.dispatch"),
        }

    def test_protocol_class_is_skipped(self, repo: FakeRepo) -> None:
        repo.write(
            f"{PACKAGE}/store/__init__.py",
            'from mcp_harness.store.records import Store\n\n__all__ = ["Store"]\n',
        )
        repo.write(
            f"{PACKAGE}/store/records.py",
            (
                "from typing import Protocol\n\n\n"
                "class Store(Protocol):\n    def get(self) -> None: ...\n"
            ),
        )

        assert self.qualnames(repo) == set()

    def test_private_names_are_skipped(self, repo: FakeRepo) -> None:
        repo.write(
            f"{PACKAGE}/edits.py",
            (
                "def _helper() -> None: ...\n\n\n"
                "class _Editor:\n    def dispatch(self) -> None: ...\n\n\n"
                "class Editor:\n"
                "    def __call__(self) -> None: ...\n\n"
                "    def _bridge(self) -> None: ...\n"
            ),
        )

        assert self.qualnames(repo) == set()

    def test_nested_defs_are_skipped(self, repo: FakeRepo) -> None:
        repo.write(
            f"{PACKAGE}/edits.py",
            (
                "def outer() -> None:\n"
                "    def inner() -> None: ...\n\n"
                "    class Local:\n"
                "        def run(self) -> None: ...\n\n\n"
                "class Editor:\n"
                "    def dispatch(self) -> None:\n"
                "        def step() -> None: ...\n\n"
                "    class Inner:\n"
                "        def run(self) -> None: ...\n"
            ),
        )

        assert self.qualnames(repo) == {
            (Path(f"{PACKAGE}/edits.py"), "outer"),
            (Path(f"{PACKAGE}/edits.py"), "Editor.dispatch"),
        }

    @pytest.mark.parametrize(
        "source",
        [
            "from pydantic import BaseModel\n\n\nclass Node(BaseModel):\n    id: str\n",
            "from typing import TypedDict\n\n\nclass State(TypedDict):\n    id: str\n",
            "from enum import Enum\n\n\nclass Mode(Enum):\n    FAST = 1\n",
            (
                "from dataclasses import dataclass\n\n\n@dataclass\n"
                "class Point:\n    x: int\n"
            ),
        ],
    )
    def test_field_only_type_contributes_nothing(
        self, repo: FakeRepo, source: str
    ) -> None:
        repo.write(f"{PACKAGE}/workflows.py", source)

        assert self.qualnames(repo) == set()

    def test_model_with_public_method_contributes_that_method(
        self, repo: FakeRepo
    ) -> None:
        repo.write(
            f"{PACKAGE}/workflows.py",
            (
                "from pydantic import BaseModel\n\n\n"
                "class Workflow(BaseModel):\n"
                "    id: str\n\n"
                "    def node(self) -> None: ...\n"
            ),
        )

        assert self.qualnames(repo) == {
            (Path(f"{PACKAGE}/workflows.py"), "Workflow.node")
        }

    def test_private_module_contributes_nothing(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/execution/__init__.py", '"""Run execution."""\n')
        repo.write(f"{PACKAGE}/execution/_graph.py", "def walk() -> None: ...\n")
        repo.write(f"{PACKAGE}/execution/__main__.py", "def main() -> None: ...\n")
        repo.write(f"{PACKAGE}/_clock.py", "def now() -> None: ...\n")

        assert self.qualnames(repo) == set()


class TestExpectedClass:
    @pytest.mark.parametrize(
        ("qualname", "expected"),
        [
            ("Listener.start", "TestStart"),
            ("create_app", "TestCreateApp"),
            ("Runs.in_", "TestIn"),
            ("truncate_and_log", "TestTruncateAndLog"),
        ],
    )
    def test_pascal_cases_the_last_segment(
        self, tmp_path: Path, qualname: str, expected: str
    ) -> None:
        assert InterfaceScan(tmp_path).expected_class(qualname) == expected


class TestMirror:
    @pytest.mark.parametrize(
        ("module_path", "expected"),
        [
            (
                "src/mcp_harness/storage/workflows.py",
                "tests/unit/storage/test_workflows.py",
            ),
            (
                "src/mcp_harness/api/routes/runs.py",
                "tests/unit/api/routes/test_runs.py",
            ),
            ("src/mcp_harness/edits.py", "tests/unit/test_edits.py"),
        ],
    )
    def test_maps_source_module_to_its_test_module(
        self, tmp_path: Path, module_path: str, expected: str
    ) -> None:
        assert InterfaceScan(tmp_path).mirror(Path(module_path)) == Path(expected)

    @pytest.mark.parametrize(
        "module_path",
        [
            "src/mcp_harness/storage/__init__.py",
            "src/mcp_harness/storage/__main__.py",
            "src/mcp_harness/storage/_mongo.py",
        ],
    )
    def test_private_module_has_no_mirror(
        self, tmp_path: Path, module_path: str
    ) -> None:
        assert InterfaceScan(tmp_path).mirror(Path(module_path)) is None


class TestGaps:
    def test_reports_the_missing_test_class(self, repo: FakeRepo) -> None:
        write_store(repo)
        repo.write(
            "tests/unit/store/test_records.py",
            "class TestGet:\n    pass\n\n\nclass TestLoad:\n    pass\n",
        )

        gaps = InterfaceScan(repo.root).gaps()

        assert [gap.render() for gap in gaps] == [
            (
                "src/mcp_harness/store/records.py:6 Records.put -> TestPut missing in"
                " tests/unit/store/test_records.py"
            )
        ]

    def test_missing_test_module_reports_every_name(self, repo: FakeRepo) -> None:
        write_store(repo)

        assert len(InterfaceScan(repo.root).gaps()) == 3

    def test_classes_of_a_mirror_test_package_count_together(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)
        repo.write(
            "tests/unit/store/test_records/test_reads.py",
            "class TestGet:\n    pass\n\n\nclass TestLoad:\n    pass\n",
        )
        repo.write(
            "tests/unit/store/test_records/test_writes.py",
            "class TestPut:\n    pass\n",
        )

        assert InterfaceScan(repo.root).gaps() == []

    def test_reports_the_missing_test_class_of_a_mirror_test_package(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)
        repo.write(
            "tests/unit/store/test_records/test_reads.py",
            "class TestGet:\n    pass\n\n\nclass TestLoad:\n    pass\n",
        )

        gaps = InterfaceScan(repo.root).gaps()

        assert [gap.render() for gap in gaps] == [
            (
                "src/mcp_harness/store/records.py:6 Records.put -> TestPut missing in"
                " tests/unit/store/test_records"
            )
        ]

    def test_classes_of_a_nested_or_helper_module_do_not_count(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)
        repo.write(
            "tests/unit/store/test_records/test_reads.py",
            "class TestGet:\n    pass\n\n\nclass TestLoad:\n    pass\n",
        )
        repo.write("tests/unit/store/test_records/writes.py", "class TestPut: ...\n")
        repo.write(
            "tests/unit/store/test_records/deeper/test_writes.py",
            "class TestPut: ...\n",
        )

        assert len(InterfaceScan(repo.root).gaps()) == 1

    def test_no_gaps_when_every_name_has_its_class(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/test_edits.py", "class TestApplyEdits:\n    pass\n")

        assert InterfaceScan(repo.root).gaps() == []


class TestStrays:
    def test_class_named_after_an_interface_is_not_a_stray(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/test_edits.py", "class TestApplyEdits:\n    pass\n")

        assert InterfaceScan(repo.root).strays() == []

    def test_class_named_after_no_interface_is_a_stray(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write(
            "tests/unit/test_edits.py",
            "class TestApplyEdits:\n    pass\n\n\nclass TestPaused:\n    pass\n",
        )

        strays = InterfaceScan(repo.root).strays()

        assert [stray.render() for stray in strays] == [
            (
                "tests/unit/test_edits.py:5 TestPaused matches no interface name"
                " of src/mcp_harness/edits.py"
            )
        ]

    def test_class_of_a_mirror_test_package_named_after_no_interface_is_a_stray(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/test_edits/__init__.py", "")
        repo.write(
            "tests/unit/test_edits/test_apply.py", "class TestApplyEdits:\n    pass\n"
        )
        repo.write(
            "tests/unit/test_edits/test_pause.py",
            "\n\nclass TestPaused:\n    pass\n",
        )

        strays = InterfaceScan(repo.root).strays()

        assert [stray.render() for stray in strays] == [
            (
                "tests/unit/test_edits/test_pause.py:3 TestPaused matches no"
                " interface name of src/mcp_harness/edits.py"
            )
        ]


class TestDuplicates:
    def test_reports_an_expected_class_in_two_modules_of_a_mirror_test_package(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write(
            "tests/unit/test_edits/test_apply_edits.py",
            "class TestApplyEdits:\n    pass\n",
        )
        repo.write(
            "tests/unit/test_edits/test_more.py",
            "\n\nclass TestApplyEdits:\n    pass\n",
        )

        duplicates = InterfaceScan(repo.root).duplicates()

        assert [duplicate.render() for duplicate in duplicates] == [
            (
                "tests/unit/test_edits/test_more.py:3 TestApplyEdits is also"
                " defined in tests/unit/test_edits/test_apply_edits.py"
            )
        ]

    def test_each_expected_class_defined_once_is_not_reported(
        self, repo: FakeRepo
    ) -> None:
        write_store(repo)
        repo.write(
            "tests/unit/store/test_records/test_get.py", "class TestGet:\n    pass\n"
        )
        repo.write(
            "tests/unit/store/test_records/test_put.py",
            "class TestPut:\n    pass\n\n\nclass TestLoad:\n    pass\n",
        )

        assert InterfaceScan(repo.root).duplicates() == []


class TestOrphans:
    def test_test_module_of_a_source_module_is_not_an_orphan(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/test_edits.py", "")
        repo.write("tests/unit/store/test_records.py", "")

        assert InterfaceScan(repo.root).orphans() == []

    def test_mirror_test_package_of_a_source_module_is_not_an_orphan(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/store/__init__.py", "")
        repo.write("tests/unit/store/test_records/__init__.py", "")
        repo.write("tests/unit/store/test_records/conftest.py", "")
        repo.write("tests/unit/store/test_records/test_reads.py", "")
        repo.write("tests/unit/store/test_records/test_writes.py", "")

        assert InterfaceScan(repo.root).orphans() == []

    def test_test_package_of_no_source_module_is_an_orphan(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/store/test_spans/test_reads.py", "")
        repo.write("tests/unit/store/test_spans/__init__.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            "tests/unit/store/test_spans/__init__.py:1 mirrors no source package",
            "tests/unit/store/test_spans/test_reads.py:1 mirrors no source module",
        ]

    def test_helper_or_nested_file_of_a_mirror_test_package_is_an_orphan(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/store/test_records/test_reads.py", "")
        repo.write("tests/unit/store/test_records/builders.py", "")
        repo.write("tests/unit/store/test_records/deeper/test_writes.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            f"tests/unit/store/test_records/builders.py:1 {_NOT_MIRRORED}",
            (
                "tests/unit/store/test_records/deeper/test_writes.py:1"
                " mirrors no source module"
            ),
        ]

    def test_mirror_test_package_beside_its_test_module_is_an_orphan(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/store/test_records.py", "")
        repo.write("tests/unit/store/test_records/test_reads.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            (
                "tests/unit/store/test_records/test_reads.py:1 mirrors a source"
                " module that has tests/unit/store/test_records.py"
            ),
        ]

    def test_feature_named_test_module_is_an_orphan(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/test_edit_spans.py", "")
        repo.write("tests/unit/store/test_records.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            "tests/unit/store/test_records.py:1 mirrors no source module",
            "tests/unit/test_edit_spans.py:1 mirrors no source module",
        ]

    def test_private_module_has_no_test_module(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/store/__main__.py", "def main() -> None: ...\n")
        repo.write("tests/unit/store/test___main__.py", "")

        assert len(InterfaceScan(repo.root).orphans()) == 1

    def test_conftest_and_init_of_a_mirrored_package_are_not_orphans(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/__init__.py", "")
        repo.write("tests/unit/conftest.py", "")
        repo.write("tests/unit/store/__init__.py", "")
        repo.write("tests/unit/store/conftest.py", "")

        assert InterfaceScan(repo.root).orphans() == []

    def test_helper_module_is_an_orphan(self, repo: FakeRepo) -> None:
        repo.write(f"{PACKAGE}/store/records.py", STORE_RECORDS)
        repo.write("tests/unit/builders.py", "")
        repo.write("tests/unit/store/asgi.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            f"tests/unit/builders.py:1 {_NOT_MIRRORED}",
            f"tests/unit/store/asgi.py:1 {_NOT_MIRRORED}",
        ]

    def test_conftest_and_init_outside_a_mirrored_package_are_orphans(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/fakes/__init__.py", "")
        repo.write("tests/unit/fakes/conftest.py", "")

        orphans = InterfaceScan(repo.root).orphans()

        assert [orphan.render() for orphan in orphans] == [
            "tests/unit/fakes/__init__.py:1 mirrors no source package",
            "tests/unit/fakes/conftest.py:1 mirrors no source package",
        ]


class TestMissingMirrors:
    def test_reports_each_public_module_without_its_test_module(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write(f"{PACKAGE}/store/errors.py", "ERROR = ValueError\n")

        missing = InterfaceScan(repo.root).missing_mirrors()

        assert [finding.render() for finding in missing] == [
            "src/mcp_harness/edits.py:1 has no test module tests/unit/test_edits.py",
            (
                "src/mcp_harness/store/errors.py:1 has no test module"
                " tests/unit/store/test_errors.py"
            ),
        ]

    def test_mirrored_and_private_modules_are_not_reported(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write(f"{PACKAGE}/__init__.py", "")
        repo.write(f"{PACKAGE}/store/__main__.py", "def main() -> None: ...\n")
        repo.write(f"{PACKAGE}/store/_clock.py", "def now() -> None: ...\n")
        repo.write("tests/unit/test_edits.py", "")

        assert InterfaceScan(repo.root).missing_mirrors() == []

    def test_module_mirrored_by_a_test_package_is_not_reported(
        self, repo: FakeRepo
    ) -> None:
        repo.write(f"{PACKAGE}/edits.py", "def apply_edits() -> None: ...\n")
        repo.write("tests/unit/test_edits/test_apply.py", "")

        assert InterfaceScan(repo.root).missing_mirrors() == []


class TestLooseTests:
    def test_reports_test_functions_at_module_level(self, repo: FakeRepo) -> None:
        repo.write(
            "tests/unit/test_edits.py",
            (
                "class TestApplyEdits:\n    def test_one(self) -> None: ...\n\n\n"
                "def test_loose() -> None: ...\n\n\n"
                "async def test_async_loose() -> None: ...\n\n\n"
                "def helper() -> None: ...\n"
            ),
        )

        loose = InterfaceScan(repo.root).loose_tests()

        assert [finding.render() for finding in loose] == [
            "tests/unit/test_edits.py:5 test_loose",
            "tests/unit/test_edits.py:8 test_async_loose",
        ]

    def test_methods_and_conftest_functions_are_not_loose(self, repo: FakeRepo) -> None:
        repo.write(
            "tests/unit/test_edits.py",
            "class TestApplyEdits:\n    def test_one(self) -> None: ...\n",
        )
        repo.write("tests/unit/conftest.py", "def test_builder() -> None: ...\n")

        assert InterfaceScan(repo.root).loose_tests() == []


def test_real_repo_has_interface_names() -> None:
    names = InterfaceScan(REPO_ROOT).interface(REPO_ROOT / PACKAGE_PATH)

    assert len(names) > 0


def test_real_repo_has_no_gaps() -> None:
    gaps = InterfaceScan(REPO_ROOT).gaps()

    assert [gap.render() for gap in gaps] == []


def test_real_repo_has_no_strays() -> None:
    strays = InterfaceScan(REPO_ROOT).strays()

    assert [stray.render() for stray in strays] == []


def test_real_repo_has_no_duplicate_test_classes() -> None:
    duplicates = InterfaceScan(REPO_ROOT).duplicates()

    assert [duplicate.render() for duplicate in duplicates] == []


def test_real_repo_has_no_orphans() -> None:
    orphans = InterfaceScan(REPO_ROOT).orphans()

    assert [orphan.render() for orphan in orphans] == []


def test_real_repo_has_a_test_module_for_every_source_module() -> None:
    missing = InterfaceScan(REPO_ROOT).missing_mirrors()

    assert [finding.render() for finding in missing] == []


def test_real_repo_has_no_loose_tests() -> None:
    loose = InterfaceScan(REPO_ROOT).loose_tests()

    assert [finding.render() for finding in loose] == []
