"""Compose names each event agent it runs after its own service.

The worker id is what tells two event agents apart in a trace, so each of the
two services sets it to its service name; a copied service that keeps the
other's id fails this gate.
"""

import re

from tests.lint.conftest import REPO_ROOT

_SERVICE = re.compile(r"^ {2}(\S+):$")
_SECTION = re.compile(r"^ {4}(\S+):")
_WORKER_ID = re.compile(r"""^ {6}WORKER_ID: (["']?)([^\s"']+)\1$""")


class ComposeWorkerIds:
    """The worker id each service of a Compose file sets in its environment."""

    @staticmethod
    def by_service(compose: str) -> dict[str, str]:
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

    def test_ignores_an_id_outside_the_environment(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment:\n"
            "      MODEL: test\n"
            "    labels:\n"
            "      WORKER_ID: one\n"
        )

        assert ComposeWorkerIds.by_service(compose) == {}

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
