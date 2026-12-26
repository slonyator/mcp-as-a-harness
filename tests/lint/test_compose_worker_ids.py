"""Compose names each event agent it runs after its own service.

The worker id is what tells two event agents apart in a trace, so each of the
two services sets it to its service name; a copied service that keeps the
other's id fails this gate.
"""

import yaml
from pydantic import BaseModel

from tests.lint.conftest import REPO_ROOT

_VARIABLE = "WORKER_ID"


class Service(BaseModel):
    """The environment of one Compose service, in its mapping or its list form."""

    environment: dict[str, str | int | float | bool | None] | list[str] = {}

    def variables(self) -> dict[str, str]:
        if isinstance(self.environment, list):
            pairs = (entry.partition("=") for entry in self.environment)
            return {name: value for name, _, value in pairs}
        return {name: str(value) for name, value in self.environment.items()}


class Compose(BaseModel):
    """The services of a Compose file, with its YAML aliases resolved."""

    services: dict[str, Service]

    @classmethod
    def parse(cls, compose: str) -> Compose:
        return cls.model_validate(yaml.safe_load(compose))

    def worker_ids(self) -> dict[str, str]:
        return {
            name: variables[_VARIABLE]
            for name, service in self.services.items()
            if _VARIABLE in (variables := service.variables())
        }


class TestComposeWorkerIds:
    def test_each_event_agent_is_named_after_its_service(self) -> None:
        compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")

        ids = Compose.parse(compose).worker_ids()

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
            "    labels:\n"
            "      WORKER_ID: three\n"
            "  c: # a comment\n"
            "    environment:\n"
            '      WORKER_ID: "two"\n'
            "  d:\n"
            "    environment:\n"
            "      - WORKER_ID=four\n"
        )

        assert Compose.parse(compose).worker_ids() == {
            "a": "one",
            "c": "two",
            "d": "four",
        }

    def test_reads_an_id_a_service_takes_from_an_alias(self) -> None:
        compose = (
            "services:\n"
            "  a:\n"
            "    environment: &named\n"
            "      WORKER_ID: one\n"
            "  b:\n"
            "    environment: *named\n"
            "  c:\n"
            "    <<: &whole\n"
            "      environment:\n"
            "        WORKER_ID: two\n"
            "  d:\n"
            "    <<: *whole\n"
        )

        assert Compose.parse(compose).worker_ids() == {
            "a": "one",
            "b": "one",
            "c": "two",
            "d": "two",
        }
