"""The route's probe deadline fits inside the Compose healthcheck of `client-agent`.

The route must answer before the healthcheck's `urlopen` gives up, and that must
happen before Compose itself stops waiting; a deadline raised past either fails
this gate.
"""

import re

from mcp_harness.client.dependencies import PROBE_TIMEOUT_SECONDS
from tests.lint.conftest import REPO_ROOT

_SERVICE = "client-agent"
_URLOPEN = re.compile(r"urlopen\([^)]*timeout=(\d+)\)")
_TIMEOUT = re.compile(r"^ {6}timeout: (\d+)s$", re.MULTILINE)


class ComposeHealthcheck:
    """The two timeouts of a service's healthcheck in a Compose file."""

    @staticmethod
    def service(compose: str, name: str) -> str:
        lines = compose.splitlines()
        start = lines.index(f"  {name}:")
        rest = lines[start + 1 :]
        end = next(
            (i for i, line in enumerate(rest) if re.match(r"^ {0,2}\S", line)),
            len(rest),
        )
        return "\n".join(rest[:end])

    @staticmethod
    def urlopen_seconds(compose: str, name: str) -> int:
        block = ComposeHealthcheck.service(compose, name)
        return int(next(_URLOPEN.finditer(block)).group(1))

    @staticmethod
    def timeout_seconds(compose: str, name: str) -> int:
        block = ComposeHealthcheck.service(compose, name)
        return int(next(_TIMEOUT.finditer(block)).group(1))


class TestComposeHealthDeadline:
    def test_the_probe_deadline_fits_inside_the_healthcheck(self) -> None:
        compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")

        urlopen = ComposeHealthcheck.urlopen_seconds(compose, _SERVICE)
        timeout = ComposeHealthcheck.timeout_seconds(compose, _SERVICE)

        assert PROBE_TIMEOUT_SECONDS < urlopen < timeout

    def test_reads_only_the_named_service(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    healthcheck:\n"
            "      test: [urlopen(x, timeout=1)]\n"
            "      timeout: 2s\n"
            "  b:\n"
            "    healthcheck:\n"
            "      test: [urlopen(x, timeout=3)]\n"
            "      timeout: 5s\n"
        )

        assert ComposeHealthcheck.urlopen_seconds(compose, "b") == 3
        assert ComposeHealthcheck.timeout_seconds(compose, "b") == 5
