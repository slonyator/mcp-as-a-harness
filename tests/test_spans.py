import logfire
from logfire.testing import CaptureLogfire

from tests.spans import attribute_levels

_INFO = 9
_TEMPLATE = "probe {value}"


class TestAttributeLevels:
    def test_a_log_exported_under_its_template_reads_as_exact(
        self, capfire: CaptureLogfire
    ) -> None:
        logfire.info("probe {value}", value=1)

        assert attribute_levels(capfire, _TEMPLATE, "value") == [(1, _INFO, True)]

    def test_a_log_with_the_template_and_another_name_is_a_candidate(
        self, capfire: CaptureLogfire
    ) -> None:
        logfire.info("probe {value}", value=1)
        logfire.info("probe {value}", value=1, _span_name="renamed")

        assert attribute_levels(capfire, _TEMPLATE, "value") == [
            (1, _INFO, True),
            (1, _INFO, False),
        ]

    def test_a_log_with_the_name_and_another_template_is_a_candidate(
        self, capfire: CaptureLogfire
    ) -> None:
        logfire.info("probe {value}", value=1)
        logfire.info("other {value}", value=1, _span_name="probe {value}")

        assert attribute_levels(capfire, _TEMPLATE, "value") == [
            (1, _INFO, True),
            (1, _INFO, False),
        ]

    def test_a_log_with_neither_is_not_a_candidate(
        self, capfire: CaptureLogfire
    ) -> None:
        logfire.info("other {value}", value=1)

        assert attribute_levels(capfire, _TEMPLATE, "value") == []
