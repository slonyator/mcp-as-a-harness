"""Gate: every package and test tier has a guide with a matching CLAUDE.md."""

import re
from pathlib import Path
from typing import Final

from tests.lint.conftest import REPO_ROOT, FakeRepo, guide_files

PACKAGE_ROOT: Final = Path("src") / "mcp_harness"
REQUIRED_TIERS: Final = ("unit", "lint", "integration", "e2e")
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


def dangling_guide_mentions(root: Path) -> list[str]:
    """Name each backticked `*/AGENTS.md` path a guide mentions that is absent."""
    return [
        f"{guide.relative_to(root)} mentions missing {mention}"
        for guide in guide_files(root)
        for mention in mentions_in(guide)
        if not (root / mention).is_file()
    ]


def guides_without_intro(root: Path) -> list[str]:
    """Name each AGENTS.md whose title is not followed by an intro paragraph."""
    problems: list[str] = []
    for guide in guide_files(root):
        lines = guide.read_text(encoding="utf-8").splitlines()
        after_title = [line for line in lines[1:] if line.strip()]
        if not after_title or after_title[0].startswith(("#", "|", "-")):
            problems.append(f"{guide.relative_to(root)}: no intro paragraph")
    return problems


def populate(repo: FakeRepo, files: dict[str, str]) -> None:
    """Write `files` into the fake repo."""
    for name, content in files.items():
        repo.write(name, content)


def test_every_package_and_tier_has_a_guide() -> None:
    assert missing_guides(REPO_ROOT, REQUIRED_TIERS) == []


def test_every_guide_has_a_claude_file() -> None:
    assert bad_claude_files(REPO_ROOT) == []


def test_every_mentioned_guide_exists() -> None:
    assert dangling_guide_mentions(REPO_ROOT) == []


def test_every_guide_has_an_intro() -> None:
    assert guides_without_intro(REPO_ROOT) == []


class TestGuidesWithoutIntro:
    def test_accepts_title_followed_by_text(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "# T\n\nWhat it holds.\n\n## Rules\n"})

        found = guides_without_intro(repo.root)

        assert found == []

    def test_flags_title_followed_by_heading(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "# T\n\n## Rules\n"})

        found = guides_without_intro(repo.root)

        assert found == ["AGENTS.md: no intro paragraph"]


class TestMissingGuides:
    def test_complete_tree_has_no_findings(self, repo: FakeRepo) -> None:
        populate(
            repo,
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

        found = missing_guides(repo.root, ("e2e",))

        assert found == []

    def test_flags_package_tests_and_tier_without_guide(self, repo: FakeRepo) -> None:
        populate(
            repo,
            {
                "AGENTS.md": "",
                "src/mcp_harness/__init__.py": "",
                "src/mcp_harness/AGENTS.md": "",
                "src/mcp_harness/pkg/__init__.py": "",
            },
        )

        found = missing_guides(repo.root, ("e2e",))

        assert found == [
            "src/mcp_harness/pkg: no AGENTS.md",
            "tests: no AGENTS.md",
            "tests/e2e: no AGENTS.md",
        ]

    def test_ignores_directories_that_are_not_packages(self, repo: FakeRepo) -> None:
        populate(
            repo,
            {
                "AGENTS.md": "",
                "src/mcp_harness/__init__.py": "",
                "src/mcp_harness/AGENTS.md": "",
                "src/mcp_harness/skills/SKILL.md": "",
                "src/mcp_harness/__pycache__/x.pyc": "",
                "tests/AGENTS.md": "",
            },
        )

        found = missing_guides(repo.root, ())

        assert found == []


class TestBadClaudeFiles:
    def test_accepts_exact_content(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "", "CLAUDE.md": "@AGENTS.md\n"})

        found = bad_claude_files(repo.root)

        assert found == []

    def test_flags_missing_and_wrong_content(self, repo: FakeRepo) -> None:
        populate(
            repo,
            {
                "AGENTS.md": "",
                "CLAUDE.md": "@AGENTS.md\nextra\n",
                "tests/AGENTS.md": "",
            },
        )

        found = bad_claude_files(repo.root)

        assert found == [
            "CLAUDE.md: content must be exactly '@AGENTS.md'",
            "tests/CLAUDE.md: missing",
        ]

    def test_skips_task_and_venv_trees(self, repo: FakeRepo) -> None:
        populate(
            repo,
            {
                "AGENTS.md": "",
                "CLAUDE.md": "@AGENTS.md\n",
                "tasks/reference/AGENTS.md": "",
                ".venv/lib/AGENTS.md": "",
            },
        )

        found = bad_claude_files(repo.root)

        assert found == []


class TestDanglingGuideMentions:
    def test_accepts_existing_mentions(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "See `tests/AGENTS.md`.", "tests/AGENTS.md": ""})

        found = dangling_guide_mentions(repo.root)

        assert found == []

    def test_flags_missing_mention(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "See `tests/gone/AGENTS.md`."})

        found = dangling_guide_mentions(repo.root)

        assert found == ["AGENTS.md mentions missing tests/gone/AGENTS.md"]

    def test_ignores_unquoted_paths(self, repo: FakeRepo) -> None:
        populate(repo, {"AGENTS.md": "See tests/gone/AGENTS.md."})

        found = dangling_guide_mentions(repo.root)

        assert found == []
