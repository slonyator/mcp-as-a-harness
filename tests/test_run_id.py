from datetime import UTC, datetime

from tests.run_id import run_id

SECOND = datetime(2026, 12, 4, 10, 42, 15, tzinfo=UTC)


class TestRunId:
    def test_ends_with_the_suffix_the_token_source_gives(self) -> None:
        text = run_id(
            branch="main", sha="907f26c", now=SECOND, token=lambda _: "cafe0123"
        )

        assert text.endswith("-907f26c-cafe0123")

    def test_asks_the_token_source_for_four_bytes(self) -> None:
        sizes: list[int] = []

        def token(size: int) -> str:
            sizes.append(size)
            return "00" * size

        _ = run_id(branch="main", sha="907f26c", now=SECOND, token=token)

        assert sizes == [4]

    def test_starts_with_the_utc_second_so_ids_sort_by_time(self) -> None:
        assert run_id(branch="main", sha="907f26c", now=SECOND).startswith(
            "20261204T104215Z-"
        )

    def test_names_the_branch_slug_and_the_commit(self) -> None:
        text = run_id(branch="chore/Run_ID branch", sha="907f26c", now=SECOND)

        assert "-chore-run-id-branch-907f26c-" in text

    def test_ends_with_a_eight_character_hex_suffix(self) -> None:
        suffix = run_id(branch="main", sha="907f26c", now=SECOND).rsplit("-", 1)[1]

        assert len(suffix) == 8
        assert int(suffix, 16) >= 0
