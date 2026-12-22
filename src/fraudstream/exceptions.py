"""Exception hierarchy shared by every pipeline stage.

Callers can catch FraudStreamError at a process boundary without hiding unrelated bugs.
"""


class FraudStreamError(Exception):
    """Base class for every error FraudStream raises on purpose."""


class DataValidationError(FraudStreamError):
    """Raised when an event or table fails validation at a pipeline boundary."""
