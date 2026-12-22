"""Tests for the exception hierarchy."""

import pytest

from fraudstream.exceptions import DataValidationError, FraudStreamError


@pytest.mark.unit
def test_data_validation_error_raised_is_caught_as_base_error() -> None:
    with pytest.raises(FraudStreamError, match="amt is negative"):
        raise DataValidationError("amt is negative")
