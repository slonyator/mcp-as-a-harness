from datetime import UTC, datetime

from tests.run_id import run_id

SECOND = datetime(2026, 12, 4, 10, 42, 15, tzinfo=UTC)


class TestRunId:
    def test_two_ids_of_one_second_and_commit_differ(self) -> None:
        first = run_id(branch="main", sha="907f26c", now=SECOND)
        second = run_id(branch="main", sha="907f26c", now=SECOND)

        assert first != second

    def test_starts_with_the_utc_second_so_ids_sort_by_time(self) -> None:
        assert run_id(branch="main", sha="907f26c", now=SECOND).startswith(
            "20261204T104215Z-"
        )

    def test_names_the_branch_slug_and_the_commit(self) -> None:
        text = run_id(branch="chore/Run_ID branch", sha="907f26c", now=SECOND)

        assert "-chore-run-id-branch-907f26c-" in text

    def test_ends_with_a_four_character_hex_suffix(self) -> None:
        suffix = run_id(branch="main", sha="907f26c", now=SECOND).rsplit("-", 1)[1]

        assert len(suffix) == 4
        assert int(suffix, 16) >= 0
