"""The id that tags every record of one `make test-telemetry` run.

It reads `<UTC second>-<branch slug>-<short sha>-<8 hex>`: it sorts by time,
names where it came from and stays unique when parallel worktrees on one
commit start in the same second.
"""

import os
import re
import secrets
import sys
from collections.abc import Callable
from datetime import UTC, datetime

SLUG_LENGTH = 24
SUFFIX_BYTES = 4
STDOUT_FILENO = 1


def branch_slug(branch: str) -> str:
    """Reduce a branch name to lowercase letters, digits and single dashes."""
    return (
        re.sub(r"[^a-z0-9]+", "-", branch.lower()).strip("-")[:SLUG_LENGTH].strip("-")
    )


def run_id(
    *,
    branch: str,
    sha: str,
    now: datetime | None = None,
    token: Callable[[int], str] = secrets.token_hex,
) -> str:
    """Build a run id for `branch` at `sha`, stamped with `now` or the current time.

    `token` returns the hex suffix for a number of random bytes.
    """
    moment = now if now is not None else datetime.now(UTC)
    stamp = moment.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    suffix = token(SUFFIX_BYTES)
    return f"{stamp}-{branch_slug(branch)}-{sha}-{suffix}"


def main() -> None:
    """Print a run id for the branch and short sha given as arguments."""
    text = run_id(branch=sys.argv[1], sha=sys.argv[2])
    _ = os.write(STDOUT_FILENO, text.encode())


if __name__ == "__main__":
    main()
