"""The README's `GET /tasks/{task_id}` row names exactly the fields of a snapshot.

The row lists the snapshot fields in backticks; a field renamed in the model but
not in the README, or the reverse, fails this gate.
"""

import re

from mcp_harness.client.gateway import Snapshot
from tests.lint.conftest import REPO_ROOT

_ROW_START = "| `GET /tasks/{task_id}` |"
_FIELD = re.compile(r"`([a-z_]+)`")


class ReadmeSnapshotFields:
    """The snapshot fields the README's API table names."""

    @staticmethod
    def names(readme: str) -> set[str]:
        row = next(line for line in readme.splitlines() if line.startswith(_ROW_START))
        return {
            match.group(1) for match in _FIELD.finditer(row.removeprefix(_ROW_START))
        }


class TestReadmeSnapshotFields:
    def test_readme_names_the_snapshot_fields(self) -> None:
        readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

        assert ReadmeSnapshotFields.names(readme) == set(Snapshot.model_fields)

    def test_names_reads_only_the_get_row(self) -> None:
        readme = f"| `POST /tasks` | `a` |\n{_ROW_START} 200 with `b` and `c`. |\n"

        assert ReadmeSnapshotFields.names(readme) == {"b", "c"}
