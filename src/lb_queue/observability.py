"""Backend-neutral queue observations and structured logging."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

LOGGER = logging.getLogger("lb_queue")

ERROR_TYPES = frozenset(
    {
        "timeout",
        "rate_limited",
        "authentication",
        "authorization",
        "connection",
        "invalid_request",
        "invalid_response",
        "configuration",
        "unknown",
    }
)


@dataclass(frozen=True, slots=True)
class QueueObservation:
    timestamp: datetime
    backend: str
    channel: str
    operation: str
    outcome: str
    duration_ms: float
    service: str = ""
    component: str = ""
    attempt: int | None = None
    event_id: str | None = None
    run_id: str | None = None
    producer: str | None = None
    error_type: str | None = None
    retryable: bool | None = None
    retry_delay_seconds: int | None = None

    @classmethod
    def create(
        cls,
        *,
        backend: str,
        channel: str,
        operation: str,
        outcome: str,
        duration_ms: float,
        service: str = "",
        component: str = "",
        attempt: int | None = None,
        event_id: str | None = None,
        run_id: str | None = None,
        producer: str | None = None,
        error_type: str | None = None,
        retryable: bool | None = None,
        retry_delay_seconds: int | None = None,
    ) -> QueueObservation:
        normalized_error = error_type
        if error_type is not None and error_type not in ERROR_TYPES:
            normalized_error = "unknown"
        return cls(
            timestamp=datetime.now(UTC),
            backend=backend,
            channel=channel,
            operation=operation,
            outcome=outcome,
            duration_ms=max(0.0, duration_ms),
            service=service,
            component=component,
            attempt=attempt,
            event_id=event_id,
            run_id=run_id,
            producer=producer,
            error_type=normalized_error,
            retryable=retryable,
            retry_delay_seconds=retry_delay_seconds,
        )


class QueueObserver(Protocol):
    def record(self, observation: QueueObservation) -> None: ...


class NullObserver:
    def record(self, observation: QueueObservation) -> None:
        return None


def _event_name(observation: QueueObservation) -> str:
    if observation.operation in {"ack", "retry"}:
        base = "queue.delivery"
        if observation.outcome == "error":
            return f"{base}.{observation.operation}_failed"
        return (
            f"{base}.{'acknowledged' if observation.operation == 'ack' else 'retried'}"
        )
    suffix = {
        "success": "succeeded",
        "empty": "empty",
        "error": "failed",
    }.get(observation.outcome, observation.outcome)
    return f"queue.{observation.operation}.{suffix}"


def _record_safely(
    observer: QueueObserver,
    observation: QueueObservation,
) -> None:
    event = _event_name(observation)
    level = (
        logging.ERROR
        if observation.outcome == "error"
        else logging.DEBUG
        if observation.outcome == "empty"
        else logging.INFO
    )
    extra = {
        "schema_version": 1,
        "event": event,
        "service": observation.service,
        "component": observation.component,
        "backend": observation.backend,
        "channel": observation.channel,
        "operation": observation.operation,
        "outcome": observation.outcome,
        "event_id": observation.event_id,
        "run_id": observation.run_id,
        "producer": observation.producer,
        "attempt": observation.attempt,
        "retry_delay_seconds": observation.retry_delay_seconds,
        "duration_ms": observation.duration_ms,
        "status": observation.outcome,
        "severity": logging.getLevelName(level).lower(),
        "error.code": observation.error_type,
        "error.type": observation.error_type,
        "error.retryable": observation.retryable,
    }
    LOGGER.log(level, "queue operation", extra=extra)
    try:
        observer.record(observation)
    except Exception:
        LOGGER.error(
            "queue observer failed",
            extra={
                "schema_version": 1,
                "event": "queue.observer.failed",
                "service": observation.service,
                "component": observation.component,
                "backend": observation.backend,
                "channel": observation.channel,
                "operation": observation.operation,
                "outcome": "error",
                "error.type": "unknown",
                "error.retryable": False,
            },
        )
