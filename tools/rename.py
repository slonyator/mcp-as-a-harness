"""Rename a Python module or top-level symbol across src/ and tests/ with rope.

Usage: rename.py WHAT TO [--root DIR]
WHAT is a file path (module rename) or FILE:Name (class, function or variable).
"""

import argparse
import re
import sys
from pathlib import Path

from rope.base.project import Project
from rope.refactor.rename import Rename

SCOPES = ("src", "tests")


def symbol_offset(source: str, name: str) -> int:
    pattern = re.compile(
        rf"^(?:(?:async\s+)?def\s+|class\s+)?(?P<name>{re.escape(name)})\b",
        re.MULTILINE,
    )
    match = pattern.search(source)
    if match is None:
        message = f"top-level name not found: {name}"
        raise SystemExit(message)
    return match.start("name")


def rename(root: Path, what: str, new_name: str) -> None:
    file_part, _, symbol = what.partition(":")
    project = Project(str(root), ropefolder=None)
    try:
        resource = project.get_file(file_part)
        offset = symbol_offset(resource.read(), symbol) if symbol else None
        scope = [
            project.get_file(path.relative_to(root).as_posix())
            for scope_dir in SCOPES
            for path in (root / scope_dir).rglob("*.py")
        ]
        changes = Rename(project, resource, offset).get_changes(
            new_name, resources=scope
        )
        project.do(changes)
    finally:
        project.close()


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("what")
    parser.add_argument("to")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    rename(args.root.resolve(), args.what, args.to)


if __name__ == "__main__":
    main(sys.argv[1:])
