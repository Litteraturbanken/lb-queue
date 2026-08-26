"""Public exception hierarchy for :mod:`lb_queue`."""


class QueueError(Exception):
    """Base class for queue errors whose messages are safe to display."""


class QueueConfigurationError(QueueError):
    """The selected queue backend is not configured correctly."""


class QueueNotConfiguredError(QueueConfigurationError):
    """The module-level queue API was used before configuration."""


class EnvelopeValidationError(QueueError, ValueError):
    """An event envelope does not satisfy the stable transport schema."""


class MessageTooLargeError(EnvelopeValidationError):
    """The serialized event envelope exceeds the transport size limit."""


class UnknownChannelError(QueueError, ValueError):
    """A logical channel has no backend mapping."""


class UnsupportedOperationError(QueueError):
    """The configured backend does not implement the requested capability."""


class BackendError(QueueError):
    """A backend operation failed."""

    retryable = False

    def __init__(self, message: str, *, error_type: str = "unknown") -> None:
        super().__init__(message)
        self.error_type = error_type


class RetryableBackendError(BackendError):
    """A backend operation may safely be attempted again."""

    retryable = True


class PermanentBackendError(BackendError):
    """A backend operation will not succeed without changing its input."""


class DeliverySettledError(QueueError):
    """A delivery was already acknowledged or returned for retry."""
