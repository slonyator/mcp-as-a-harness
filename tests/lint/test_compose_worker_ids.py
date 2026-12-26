"""Compose names each event agent it runs after its own service.

The worker id is what tells two event agents apart in a trace, so each of the
two services sets it to its service name; a copied service that keeps the
other's id fails this gate.
"""

import re

import pytest

from tests.lint.conftest import REPO_ROOT

_SERVICE = re.compile(r"^ {2}(\S+):$")
_SECTION = re.compile(r"^ {4}(\S+):")
_WORKER_ID = re.compile(r"""^ {6}WORKER_ID: (["']?)([^\s"']+)\1$""")


class ComposeWorkerIds:
    """The worker id each service of a Compose file sets in its environment.

    The file is scanned by line, not parsed, so the scan fails closed: every
    mention of the variable must be an id it attributed to a service.
    """

    @staticmethod
    def by_service(compose: str) -> dict[str, str]:
        """Map each service to its worker id.

        Raises:
            ValueError: The file mentions the variable somewhere the scan
                could not attribute to one service's environment.
        """
        ids = ComposeWorkerIds.scanned(compose)
        mentions = compose.count("WORKER_ID")
        if mentions != len(ids):
            noun = "worker id" if mentions == 1 else "worker ids"
            msg = f"{mentions} {noun} mentioned, {len(ids)} read from an environment"
            raise ValueError(msg)
        return ids

    @staticmethod
    def scanned(compose: str) -> dict[str, str]:
        ids: dict[str, str] = {}
        service = section = ""
        for line in compose.splitlines():
            if named := _SERVICE.match(line):
                service, section = named.group(1), ""
            elif opened := _SECTION.match(line):
                section = opened.group(1)
            elif section == "environment" and (worker_id := _WORKER_ID.match(line)):
                ids[service] = worker_id.group(2)
        return ids


class TestComposeWorkerIds:
    def test_each_event_agent_is_named_after_its_service(self) -> None:
        compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")

        ids = ComposeWorkerIds.by_service(compose)

        assert ids == {
            "worker-agent-1": "worker-agent-1",
            "worker-agent-2": "worker-agent-2",
        }

    def test_reads_the_id_of_the_service_that_sets_it(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment:\n"
            "      WORKER_ID: one\n"
            "  b:\n"
            "    environment:\n"
            "      MODEL: test\n"
            "  c:\n"
            "    environment:\n"
            "      WORKER_ID: two\n"
        )

        assert ComposeWorkerIds.by_service(compose) == {"a": "one", "c": "two"}

    def test_rejects_an_id_outside_the_environment(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment:\n"
            "      MODEL: test\n"
            "    labels:\n"
            "      WORKER_ID: one\n"
        )

        with pytest.raises(ValueError, match="1 worker id"):
            _ = ComposeWorkerIds.by_service(compose)

    def test_rejects_an_id_under_a_service_header_it_cannot_read(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment:\n"
            "      WORKER_ID: one\n"
            "  b: # a copy of a\n"
            "    environment:\n"
            "      WORKER_ID: one\n"
        )

        with pytest.raises(ValueError, match="2 worker ids"):
            _ = ComposeWorkerIds.by_service(compose)

    def test_reads_a_quoted_id(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment:\n"
            '      WORKER_ID: "one"\n'
            "  b:\n"
            "    environment:\n"
            "      WORKER_ID: 'two'\n"
        )

        assert ComposeWorkerIds.by_service(compose) == {"a": "one", "b": "two"}
