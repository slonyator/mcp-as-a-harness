"""Find interface names of `src/mcp_harness` that have no `Test<Name>` class,
test classes that match no interface name, source modules with no test module,
and unit test files that mirror no source module.

Rule: every interface name has a `Test<Name>` class in the test module that
mirrors its defining module (`src/mcp_harness/pkg/mod.py` ->
`tests/unit/pkg/test_mod.py`, `src/mcp_harness/mod.py` ->
`tests/unit/test_mod.py`). In place of that test module, a mirror test package
`tests/unit/pkg/test_mod/` may hold the classes in its top-level `test_*.py`
modules, which count together; an expected class defined in more than one of
them is a duplicate. `<Name>` is the PascalCase of the last dotted
segment (`Listener.start` -> `TestStart`).

Interface names are the exported functions, and the public methods of the
exported classes, of a package that declares `__all__`; for a module of that
package that `__all__` exports nothing from, for a package without `__all__`
and for each top-level module, every public function and every public method
of every public class. `Protocol` classes contribute nothing. A
class contributes only methods written in its own body, so a pydantic model, a
dataclass, a `TypedDict`, a `NamedTuple` or an `Enum` with only fields or
members contributes nothing, and one with a public method contributes that
method; a field-only type is proven through the functions that build and read
it. An alias in `__init__.py` (`from mcp_harness.pkg.mod import Records as
Rows`) maps to the original name `Records`. An `__all__` entry that is not
imported in `__init__.py` (including one defined there) is a `ValueError`. A
module whose last path segment starts with `_` (`__init__.py`, `__main__.py`)
is private and contributes no interface names and has no mirror test module.

The other direction: a `Test*` class of a mirror test module whose name is not
the expected class of an interface name of the mirrored source module is a
stray. A source module with no interface name is not checked for strays.

Every public source module has its mirror test module or package, whether or
not it has an interface name.

The unit tree is an exact mirror of the package: every `.py` file in it is a
mirror test module, or a `conftest.py` or `__init__.py` in a directory that
mirrors a source package, or a `test_*.py`, `conftest.py` or `__init__.py` at
the top of a mirror test package. Any other file is an orphan: a `test_*.py`
file that mirrors no source module (a test package split by theme, nested in a
mirror test package or beside the mirror test module included), a helper
module, or a `conftest.py` or `__init__.py` in a directory that mirrors no
source package. A test function at module level of a unit test module is
loose.

Enforced on the real repo by `test_real_repo_has_no_gaps`,
`test_real_repo_has_no_strays`, `test_real_repo_has_no_duplicate_test_classes`,
`test_real_repo_has_no_orphans`,
`test_real_repo_has_a_test_module_for_every_source_module` and
`test_real_repo_has_no_loose_tests` in `tests/lint/test_interface_scan.py`
(`uv run pytest tests/lint --no-cov`).
"""

import ast
from pathlib import Path
from typing import NamedTuple, TypeIs, final

from tests.lint.conftest import python_sources

PACKAGE = Path("src", "mcp_harness")
UNIT_TESTS = Path("tests", "unit")
PACKAGE_FILES = frozenset({"conftest.py", "__init__.py"})


class Name(NamedTuple):
    """One interface name, addressed by the module and line that define it."""

    module_path: Path
    qualname: str
    lineno: int


class Gap(NamedTuple):
    """An interface name with no matching `Test<Name>` class in its mirror."""

    name: Name
    expected_class: str
    test_module: Path

    def render(self) -> str:
        return (
            f"{self.name.module_path.as_posix()}:{self.name.lineno}"
            f" {self.name.qualname} -> {self.expected_class} missing in"
            f" {self.test_module.as_posix()}"
        )


class Stray(NamedTuple):
    """A test class named after no interface name of the module it mirrors."""

    name: str
    lineno: int
    test_file: Path
    module_path: Path

    def render(self) -> str:
        return (
            f"{self.test_file.as_posix()}:{self.lineno} {self.name} matches no"
            f" interface name of {self.module_path.as_posix()}"
        )


class Finding(NamedTuple):
    """A unit test file or function that breaks the layout rule."""

    path: Path
    lineno: int
    message: str

    def render(self) -> str:
        return f"{self.path.as_posix()}:{self.lineno} {self.message}"


@final
class InterfaceScan:
    """Compute the interface names of `src/mcp_harness` and their expected tests."""

    def __init__(self, repo_root: Path) -> None:
        self._repo_root: Path = repo_root

    def interface(self, package_dir: Path) -> list[Name]:
        names: list[Name] = []
        entries = {
            package_dir / path.relative_to(package_dir).parts[0]
            for path in python_sources(package_dir)
        }
        for entry in sorted(entries):
            if entry.is_dir():
                names.extend(self._package_interface(entry))
            elif not entry.name.startswith("_"):
                names.extend(self._module_public_names(entry))
        return names

    def expected_class(self, qualname: str) -> str:
        last = qualname.rsplit(".", 1)[-1].rstrip("_")
        pascal = "".join(part.capitalize() for part in last.split("_") if part)
        return f"Test{pascal}"

    def mirror(self, module_path: Path) -> Path | None:
        *packages, filename = module_path.parts[len(PACKAGE.parts) :]
        if filename.startswith("_"):
            return None
        return UNIT_TESTS.joinpath(*packages, f"test_{filename}")

    def gaps(self) -> list[Gap]:
        gaps: list[Gap] = []
        classes_by_module: dict[Path, set[str]] = {}
        for name in self.interface(self._repo_root / PACKAGE):
            test_module = self.mirror(name.module_path)
            if test_module is None:
                continue
            if test_module not in classes_by_module:
                classes_by_module[test_module] = self._test_classes(test_module)
            expected = self.expected_class(name.qualname)
            if expected not in classes_by_module[test_module]:
                gaps.append(Gap(name, expected, self._located(test_module)))
        return gaps

    def strays(self) -> list[Stray]:
        expected_by_module, source_by_module = self._expected_by_module()
        return [
            Stray(node.name, node.lineno, test_file, source_by_module[test_module])
            for test_module, expected in expected_by_module.items()
            for test_file, node in self._test_class_nodes(test_module)
            if node.name.startswith("Test") and node.name not in expected
        ]

    def duplicates(self) -> list[Finding]:
        expected_by_module, _ = self._expected_by_module()
        findings: list[Finding] = []
        for test_module, expected in expected_by_module.items():
            first: dict[str, Path] = {}
            for test_file, node in self._test_class_nodes(test_module):
                if node.name not in expected:
                    continue
                if node.name in first:
                    message = (
                        f"{node.name} is also defined in {first[node.name].as_posix()}"
                    )
                    findings.append(Finding(test_file, node.lineno, message))
                else:
                    first[node.name] = test_file
        return findings

    def _expected_by_module(
        self,
    ) -> tuple[dict[Path, set[str]], dict[Path, Path]]:
        """The expected test classes of each mirror, and the source it mirrors."""
        expected_by_module: dict[Path, set[str]] = {}
        source_by_module: dict[Path, Path] = {}
        for name in self.interface(self._repo_root / PACKAGE):
            test_module = self.mirror(name.module_path)
            if test_module is None:
                continue
            expected_by_module.setdefault(test_module, set()).add(
                self.expected_class(name.qualname)
            )
            source_by_module[test_module] = name.module_path
        return expected_by_module, source_by_module

    def missing_mirrors(self) -> list[Finding]:
        findings: list[Finding] = []
        for module_path in python_sources(self._repo_root / PACKAGE):
            relative = module_path.relative_to(self._repo_root)
            test_module = self.mirror(relative)
            if (
                test_module is not None
                and not (self._repo_root / self._located(test_module)).exists()
            ):
                findings.append(
                    Finding(relative, 1, f"has no test module {test_module.as_posix()}")
                )
        return findings

    def orphans(self) -> list[Finding]:
        package = self._repo_root / PACKAGE
        unit = self._repo_root / UNIT_TESTS
        sources = [path.relative_to(package) for path in python_sources(package)]
        modules = {
            path.with_suffix("") for path in sources if not path.name.startswith("_")
        }
        packages = {parent for path in sources for parent in path.parents}
        findings: list[Finding] = []
        for test_file in python_sources(unit):
            problem = self._layout_problem(
                test_file.relative_to(unit), modules, packages
            )
            if problem is not None:
                findings.append(
                    Finding(test_file.relative_to(self._repo_root), 1, problem)
                )
        return findings

    def loose_tests(self) -> list[Finding]:
        return [
            Finding(test_file.relative_to(self._repo_root), node.lineno, node.name)
            for test_file in self._unit_test_files()
            for node in ast.parse(test_file.read_text(encoding="utf-8")).body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name.startswith("test_")
        ]

    def _unit_test_files(self) -> list[Path]:
        return [
            path
            for path in python_sources(self._repo_root / UNIT_TESTS)
            if path.name.startswith("test_")
        ]

    def _located(self, test_module: Path) -> Path:
        """The mirror test module, or its mirror test package when only that exists."""
        package = test_module.with_suffix("")
        if (self._repo_root / test_module).exists() or not (
            self._repo_root / package
        ).is_dir():
            return test_module
        return package

    def _layout_problem(
        self, relative: Path, modules: set[Path], packages: set[Path]
    ) -> str | None:
        """Why a file of the unit tree breaks the mirror, or `None` when it fits."""
        mirror_package = relative.parent
        if (
            mirror_package.name.startswith("test_")
            and mirror_package.parent / mirror_package.name.removeprefix("test_")
            in modules
        ):
            return self._package_layout_problem(relative)
        if relative.name.startswith("test_"):
            mirrored = relative.parent / relative.stem.removeprefix("test_")
            return None if mirrored in modules else "mirrors no source module"
        if relative.name not in PACKAGE_FILES:
            return "is not a mirror test module, conftest.py or __init__.py"
        if relative.parent not in packages:
            return "mirrors no source package"
        return None

    def _package_layout_problem(self, relative: Path) -> str | None:
        """Why a file at the top of a mirror test package breaks the mirror."""
        test_module = UNIT_TESTS / relative.parent.with_suffix(".py")
        if (self._repo_root / test_module).exists():
            return f"mirrors a source module that has {test_module.as_posix()}"
        if relative.name.startswith("test_") or relative.name in PACKAGE_FILES:
            return None
        return "is not a mirror test module, conftest.py or __init__.py"

    def _test_classes(self, test_module: Path) -> set[str]:
        return {node.name for _, node in self._test_class_nodes(test_module)}

    def _test_class_nodes(self, test_module: Path) -> list[tuple[Path, ast.ClassDef]]:
        """Top-level classes of the mirror module or of the top-level test modules
        of its mirror test package, none when neither exists."""
        located = self._located(test_module)
        directory = self._repo_root / located
        if located == test_module:
            files = [test_module] if directory.exists() else []
        else:
            files = sorted(
                path.relative_to(self._repo_root)
                for path in directory.glob("test_*.py")
            )
        return [
            (test_file, node)
            for test_file in files
            for node in ast.parse(
                (self._repo_root / test_file).read_text(encoding="utf-8")
            ).body
            if isinstance(node, ast.ClassDef)
        ]

    def _package_interface(self, package_dir: Path) -> list[Name]:
        init_path = package_dir / "__init__.py"
        if not init_path.exists():
            return []
        exported = self._exported_modules(init_path)
        if exported is None:
            return [
                name
                for module_path in python_sources(package_dir)
                if not module_path.name.startswith("_")
                for name in self._module_public_names(module_path)
            ]
        exporting = {module_path for module_path, _ in exported}
        return [
            *(
                name
                for module_path, symbol in exported
                for name in self._module_public_names(module_path)
                if name.qualname.split(".")[0] == symbol
            ),
            *(
                name
                for module_path in python_sources(package_dir)
                if not module_path.name.startswith("_") and module_path not in exporting
                for name in self._module_public_names(module_path)
            ),
        ]

    def _exported_modules(self, init_path: Path) -> list[tuple[Path, str]] | None:
        """Each `__all__` name mapped to the module and original symbol it is
        imported from, or `None` when the package declares no `__all__`."""
        tree = ast.parse(init_path.read_text(encoding="utf-8"))
        all_names = self._all_list(tree)
        if all_names is None:
            return None
        module_by_name = self._imported_module_by_name(tree)
        missing = [name for name in all_names if name not in module_by_name]
        if missing:
            message = f"{init_path} exports {missing[0]!r} but does not import it"
            raise ValueError(message)
        return [module_by_name[name] for name in all_names]

    def _all_list(self, tree: ast.Module) -> list[str] | None:
        for node in tree.body:
            value = self._all_value(node)
            if isinstance(value, (ast.List, ast.Tuple)):
                return [
                    item.value
                    for item in value.elts
                    if isinstance(item, ast.Constant) and isinstance(item.value, str)
                ]
        return None

    def _all_value(self, node: ast.stmt) -> ast.expr | None:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and self._is_all(node.targets[0])
        ):
            return node.value
        if isinstance(node, ast.AnnAssign) and self._is_all(node.target):
            return node.value
        return None

    def _is_all(self, target: ast.expr) -> bool:
        return isinstance(target, ast.Name) and target.id == "__all__"

    def _imported_module_by_name(self, tree: ast.Module) -> dict[str, tuple[Path, str]]:
        module_by_name: dict[str, tuple[Path, str]] = {}
        for node in tree.body:
            if not isinstance(node, ast.ImportFrom) or node.module is None:
                continue
            dotted = self._repo_root.joinpath("src", *node.module.split("."))
            module_path = dotted.with_suffix(".py")
            for alias in node.names:
                module_by_name[alias.asname or alias.name] = (module_path, alias.name)
        return module_by_name

    def _module_public_names(self, module_path: Path) -> list[Name]:
        tree = ast.parse(module_path.read_text(encoding="utf-8"))
        rel = module_path.relative_to(self._repo_root)
        names: list[Name] = []
        for node in tree.body:
            if not self._is_public_def(node):
                continue
            if isinstance(node, ast.ClassDef):
                names.extend(self._class_methods(node, rel))
            else:
                names.append(Name(rel, node.name, node.lineno))
        return names

    def _class_methods(self, class_node: ast.ClassDef, rel: Path) -> list[Name]:
        if self._is_protocol(class_node):
            return []
        return [
            Name(rel, f"{class_node.name}.{item.name}", item.lineno)
            for item in class_node.body
            if self._is_public_def(item) and not isinstance(item, ast.ClassDef)
        ]

    def _is_public_def(
        self, node: ast.stmt
    ) -> TypeIs[ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef]:
        return isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
        ) and not node.name.startswith("_")

    def _is_protocol(self, class_node: ast.ClassDef) -> bool:
        return any(self._names_protocol(base) for base in class_node.bases)

    def _names_protocol(self, base: ast.expr) -> bool:
        if isinstance(base, ast.Name):
            return base.id == "Protocol"
        if isinstance(base, ast.Attribute):
            return base.attr == "Protocol"
        if isinstance(base, ast.Subscript):
            return self._names_protocol(base.value)
        return False
