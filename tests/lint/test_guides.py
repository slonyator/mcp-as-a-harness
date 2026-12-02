"""Gate: every package and test tier has a guide with a matching CLAUDE.md."""

import re
from pathlib import Path
from typing import Final

import pytest

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
PACKAGE_ROOT: Final = Path("src") / "mcp_harness"
TIERS: Final = ("unit", "lint", "integration", "e2e")
REQUIRED_TIERS: Final = ("integration", "e2e")
CLAUDE_CONTENT: Final = "@AGENTS.md\n"
_GUIDE_PATH: Final = re.compile(r"`([^`\s]+/AGENTS\.md)`")


def package_dirs(root: Path) -> list[Path]:
    """List the Python package directories under the package root."""
    package_root = root / PACKAGE_ROOT
    found = [package_root, *package_root.rglob("*")]
    return [
        path
        for path in found
        if path.is_dir()
        and path.name != "__pycache__"
        and (path / "__init__.py").is_file()
    ]


def required_guide_dirs(root: Path, tiers: tuple[str, ...]) -> list[Path]:
    """List every directory that must hold an AGENTS.md."""
    tests = root / "tests"
    return [root, *package_dirs(root), tests, *(tests / tier for tier in tiers)]


def missing_guides(root: Path, tiers: tuple[str, ...]) -> list[str]:
    """Name each required directory without an AGENTS.md."""
    return [
        f"{directory.relative_to(root)}: no AGENTS.md"
        for directory in required_guide_dirs(root, tiers)
        if not (directory / "AGENTS.md").is_file()
    ]


def guide_files(root: Path) -> list[Path]:
    """List the AGENTS.md files of the repository, not those of tools or tasks."""
    return [
        guide
        for guide in sorted(root.rglob("AGENTS.md"))
        if not {".venv", "tasks"} & set(guide.relative_to(root).parts)
    ]


def bad_claude_files(root: Path) -> list[str]:
    """Name each AGENTS.md whose sibling CLAUDE.md is not exactly `@AGENTS.md`."""
    problems: list[str] = []
    for guide in guide_files(root):
        claude = guide.with_name("CLAUDE.md")
        shown = claude.relative_to(root)
        if not claude.is_file():
            problems.append(f"{shown}: missing")
        elif claude.read_text(encoding="utf-8") != CLAUDE_CONTENT:
            problems.append(f"{shown}: content must be exactly '@AGENTS.md'")
    return problems


def mentions_in(guide: Path) -> list[str]:
    """List the backticked `*/AGENTS.md` paths a guide mentions."""
    text = guide.read_text(encoding="utf-8")
    return [match[1] for match in _GUIDE_PATH.finditer(text)]


def dangling_guide_mentions(root: Path, deferred: frozenset[str]) -> list[str]:
    """Name each backticked `*/AGENTS.md` path a guide mentions that is absent."""
    return [
        f"{guide.relative_to(root)} mentions missing {mention}"
        for guide in guide_files(root)
        for mention in mentions_in(guide)
        if mention not in deferred and not (root / mention).is_file()
    ]


def deferred_mentions() -> frozenset[str]:
    """Guides of tiers that land from other branches, until they are required."""
    pending = (tier for tier in TIERS if tier not in REQUIRED_TIERS)
    return frozenset(f"tests/{tier}/AGENTS.md" for tier in pending)


def write_tree(root: Path, files: dict[str, str]) -> None:
    """Create `files` under `root`."""
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(content, encoding="utf-8")


def test_every_package_and_tier_has_a_guide() -> None:
    assert missing_guides(REPO_ROOT, REQUIRED_TIERS) == []


def test_every_guide_has_a_claude_file() -> None:
    assert bad_claude_files(REPO_ROOT) == []


def test_every_mentioned_guide_exists() -> None:
    assert dangling_guide_mentions(REPO_ROOT, deferred_mentions()) == []


def test_required_tiers_are_known_tiers() -> None:
    assert set(REQUIRED_TIERS) <= set(TIERS)


class TestMissingGuides:
    def test_complete_tree_has_no_findings(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {
                "AGENTS.md": "",
                "src/mcp_harness/__init__.py": "",
                "src/mcp_harness/AGENTS.md": "",
                "src/mcp_harness/pkg/__init__.py": "",
                "src/mcp_harness/pkg/AGENTS.md": "",
                "tests/AGENTS.md": "",
                "tests/e2e/AGENTS.md": "",
            },
        )

        found = missing_guides(tmp_path, ("e2e",))

        assert found == []

    def test_flags_package_tests_and_tier_without_guide(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {
                "AGENTS.md": "",
                "src/mcp_harness/__init__.py": "",
                "src/mcp_harness/AGENTS.md": "",
                "src/mcp_harness/pkg/__init__.py": "",
            },
        )

        found = missing_guides(tmp_path, ("e2e",))

        assert found == [
            "src/mcp_harness/pkg: no AGENTS.md",
            "tests: no AGENTS.md",
            "tests/e2e: no AGENTS.md",
        ]

    def test_ignores_directories_that_are_not_packages(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {
                "AGENTS.md": "",
                "src/mcp_harness/__init__.py": "",
                "src/mcp_harness/AGENTS.md": "",
                "src/mcp_harness/skills/SKILL.md": "",
                "src/mcp_harness/__pycache__/x.pyc": "",
                "tests/AGENTS.md": "",
            },
        )

        found = missing_guides(tmp_path, ())

        assert found == []


class TestBadClaudeFiles:
    def test_accepts_exact_content(self, tmp_path: Path) -> None:
        write_tree(tmp_path, {"AGENTS.md": "", "CLAUDE.md": "@AGENTS.md\n"})

        found = bad_claude_files(tmp_path)

        assert found == []

    def test_flags_missing_and_wrong_content(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {
                "AGENTS.md": "",
                "CLAUDE.md": "@AGENTS.md\nextra\n",
                "tests/AGENTS.md": "",
            },
        )

        found = bad_claude_files(tmp_path)

        assert found == [
            "CLAUDE.md: content must be exactly '@AGENTS.md'",
            "tests/CLAUDE.md: missing",
        ]

    def test_skips_task_and_venv_trees(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {"tasks/reference/AGENTS.md": "", ".venv/lib/AGENTS.md": ""},
        )

        found = bad_claude_files(tmp_path)

        assert found == []


class TestDanglingGuideMentions:
    def test_accepts_existing_mentions(self, tmp_path: Path) -> None:
        write_tree(
            tmp_path,
            {"AGENTS.md": "See `tests/AGENTS.md`.", "tests/AGENTS.md": ""},
        )

        found = dangling_guide_mentions(tmp_path, frozenset())

        assert found == []

    def test_flags_missing_mention(self, tmp_path: Path) -> None:
        write_tree(tmp_path, {"AGENTS.md": "See `tests/gone/AGENTS.md`."})

        found = dangling_guide_mentions(tmp_path, frozenset())

        assert found == ["AGENTS.md mentions missing tests/gone/AGENTS.md"]

    def test_deferred_mention_is_allowed(self, tmp_path: Path) -> None:
        write_tree(tmp_path, {"AGENTS.md": "See `tests/unit/AGENTS.md`."})

        found = dangling_guide_mentions(tmp_path, frozenset({"tests/unit/AGENTS.md"}))

        assert found == []

    def test_ignores_unquoted_paths(self, tmp_path: Path) -> None:
        write_tree(tmp_path, {"AGENTS.md": "See tests/gone/AGENTS.md."})

        found = dangling_guide_mentions(tmp_path, frozenset())

        assert found == []


@pytest.mark.parametrize("tier", ["unit", "lint"])
def test_deferred_tiers_are_the_ones_not_required(tier: str) -> None:
    assert f"tests/{tier}/AGENTS.md" in deferred_mentions()
