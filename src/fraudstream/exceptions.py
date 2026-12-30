"""Exception hierarchy shared by every pipeline stage.

Callers can catch FraudStreamError at a process boundary without hiding unrelated bugs.
"""


class FraudStreamError(Exception):
    """Base class for every error FraudStream raises on purpose."""


class DataValidationError(FraudStreamError):
    """Raised when an event or table fails validation at a pipeline boundary."""


class ClockNotStartedError(FraudStreamError):
    """Raised when event time is read before the first event has set it."""


class ConfigurationError(FraudStreamError):
    """Raised when a file in config/ lacks a requested entry or holds invalid values."""


class ModelRegistryError(FraudStreamError):
    """Raised when the registry lacks a model version, alias or tag that a stage needs."""


class LoadTestError(FraudStreamError):
    """Raised when a load test cannot start, or the system does not recover from it in time."""


class DemoError(FraudStreamError):
    """Raised when a step of the scripted demo does not have its expected outcome."""


class DocumentationError(FraudStreamError):
    """Raised when a page in docs/ or the README lacks something that a script reads from it."""


class EventDeliveryError(FraudStreamError):
    """Raised when Kafka does not accept a message."""


class MessageTooLargeError(EventDeliveryError):
    """Raised when a message is larger than Kafka allows, so sending it again cannot work."""
