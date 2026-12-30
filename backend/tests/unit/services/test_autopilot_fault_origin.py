"""A failure location is useful without recording provider messages or secrets."""

import pytest
from src.exceptions import DomainValidationError
from src.services.autopilot import _fault_origin


@pytest.mark.parametrize(
    "error",
    [
        DomainValidationError("credential-fixture-not-for-logs"),
        OSError("credential-fixture-not-for-logs"),
    ],
)
def test_fault_origin_identifies_the_innermost_code_without_exception_detail(error):
    def failing_operation():
        raise error

    try:
        failing_operation()
    except type(error) as caught:
        origin = _fault_origin(caught)
    assert ".failing_operation:" in origin
    assert "credential-fixture" not in origin
    assert "/" not in origin and "\\" not in origin


def test_unraised_error_does_not_invent_a_failure_location():
    assert _fault_origin(DomainValidationError("private-fixture")) == "unavailable"
