"""Backend-neutral queue API."""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from .envelope import EventEnvelope
from .errors import (
    BackendError,
    DeliverySettledError,
    QueueNotConfiguredError,
    UnknownChannelError,
    UnsupportedOperationError,
)
from .observability import NullObserver, QueueObservation, QueueObserver, _record_safely
from .protocols import BackendDelivery


def _channel(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise UnknownChannelError("logical channel must be a non-empty string")
    return value


def _run_id(envelope: EventEnvelope) -> str | None:
    value = envelope.payload.get("run_id")
    return value if isinstance(value, str) and value else None


def _error_fields(error: BaseException) -> tuple[str, bool]:
    if isinstance(error, BackendError):
        return error.error_type, error.retryable
    return "unknown", False


class ObservedDelivery:
    """A backend delivery whose terminal action is observed exactly once."""

    def __init__(
        self,
        delivery: BackendDelivery,
        *,
        backend: str,
        channel: str,
        observer: QueueObserver | None = None,
        service: str = "",
        component: str = "",
    ) -> None:
        self._delivery = delivery
        self._backend = backend
        self._channel = channel
        self._observer = observer or NullObserver()
        self._service = service
        self._component = component
        self._settled = False

    @property
    def envelope(self) -> EventEnvelope:
        return self._delivery.envelope

    @property
    def attempt(self) -> int:
        return self._delivery.attempt

    def _observation(
        self,
        *,
        operation: str,
        outcome: str,
        started: float,
        error: BaseException | None = None,
        retry_delay_seconds: int | None = None,
    ) -> QueueObservation:
        error_type, retryable = (None, None)
        if error is not None:
            error_type, retryable = _error_fields(error)
        return QueueObservation.create(
            backend=self._backend,
            channel=self._channel,
            operation=operation,
            outcome=outcome,
            duration_ms=(time.monotonic() - started) * 1000,
            service=self._service,
            component=self._component,
            attempt=self.attempt,
            event_id=self.envelope.event_id,
            run_id=_run_id(self.envelope),
            producer=self.envelope.producer,
            error_type=error_type,
            retryable=retryable,
            retry_delay_seconds=retry_delay_seconds,
        )

    async def ack(self) -> None:
        if self._settled:
            raise DeliverySettledError("delivery has already been settled")
        started = time.monotonic()
        try:
            await self._delivery.ack()
        except BaseException as error:
            _record_safely(
                self._observer,
                self._observation(
                    operation="ack", outcome="error", started=started, error=error
                ),
            )
            raise
        self._settled = True
        _record_safely(
            self._observer,
            self._observation(operation="ack", outcome="success", started=started),
        )

    async def retry(self, *, delay_seconds: int = 0) -> None:
        if self._settled:
            raise DeliverySettledError("delivery has already been settled")
        if type(delay_seconds) is not int or delay_seconds < 0:
            raise ValueError("delay_seconds must be a non-negative integer")
        started = time.monotonic()
        try:
            await self._delivery.retry(delay_seconds=delay_seconds)
        except BaseException as error:
            _record_safely(
                self._observer,
                self._observation(
                    operation="retry",
                    outcome="error",
                    started=started,
                    error=error,
                    retry_delay_seconds=delay_seconds,
                ),
            )
            raise
        self._settled = True
        _record_safely(
            self._observer,
            self._observation(
                operation="retry",
                outcome="success",
                started=started,
                retry_delay_seconds=delay_seconds,
            ),
        )


class Queue:
    """Queue operations bound to one explicit backend."""

    def __init__(
        self,
        backend: Any,
        *,
        observer: QueueObserver | None = None,
        service: str = "",
        component: str = "",
    ) -> None:
        self.backend = backend
        self.observer = observer or NullObserver()
        self.service = service
        self.component = component

    @property
    def backend_name(self) -> str:
        name = getattr(self.backend, "name", None)
        return name if isinstance(name, str) and name else "unknown"

    async def publish(
        self,
        channel: str,
        payload: Mapping[str, Any],
        *,
        event_id: str,
        producer: str,
        occurred_at: datetime | None = None,
    ) -> EventEnvelope:
        logical_channel = _channel(channel)
        publish = getattr(self.backend, "publish", None)
        if publish is None:
            raise UnsupportedOperationError("configured backend cannot publish")
        envelope = EventEnvelope.create(
            event_type=logical_channel,
            event_id=event_id,
            producer=producer,
            payload=payload,
            occurred_at=occurred_at,
        )
        started = time.monotonic()
        try:
            await publish(logical_channel, envelope)
        except BaseException as error:
            error_type, retryable = _error_fields(error)
            observation = QueueObservation.create(
                backend=self.backend_name,
                channel=logical_channel,
                operation="publish",
                outcome="error",
                duration_ms=(time.monotonic() - started) * 1000,
                service=self.service,
                component=self.component,
                event_id=envelope.event_id,
                run_id=_run_id(envelope),
                producer=envelope.producer,
                error_type=error_type,
                retryable=retryable,
            )
            _record_safely(self.observer, observation)
            raise
        observation = QueueObservation.create(
            backend=self.backend_name,
            channel=logical_channel,
            operation="publish",
            outcome="success",
            duration_ms=(time.monotonic() - started) * 1000,
            service=self.service,
            component=self.component,
            event_id=envelope.event_id,
            run_id=_run_id(envelope),
            producer=envelope.producer,
        )
        _record_safely(self.observer, observation)
        return envelope

    async def receive(
        self,
        channel: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int = 600,
    ) -> list[ObservedDelivery]:
        logical_channel = _channel(channel)
        receive = getattr(self.backend, "receive", None)
        if receive is None:
            raise UnsupportedOperationError("configured backend cannot receive")
        started = time.monotonic()
        try:
            deliveries = await receive(
                logical_channel,
                max_messages=max_messages,
                visibility_timeout=visibility_timeout,
            )
        except BaseException as error:
            error_type, retryable = _error_fields(error)
            observation = QueueObservation.create(
                backend=self.backend_name,
                channel=logical_channel,
                operation="receive",
                outcome="error",
                duration_ms=(time.monotonic() - started) * 1000,
                service=self.service,
                component=self.component,
                error_type=error_type,
                retryable=retryable,
            )
            _record_safely(self.observer, observation)
            raise

        outcome = "success" if deliveries else "empty"
        observation = QueueObservation.create(
            backend=self.backend_name,
            channel=logical_channel,
            operation="receive",
            outcome=outcome,
            duration_ms=(time.monotonic() - started) * 1000,
            service=self.service,
            component=self.component,
        )
        _record_safely(self.observer, observation)
        return [
            ObservedDelivery(
                delivery,
                backend=self.backend_name,
                channel=logical_channel,
                observer=self.observer,
                service=self.service,
                component=self.component,
            )
            for delivery in deliveries
        ]

    async def aclose(self) -> None:
        close = getattr(self.backend, "aclose", None)
        if close is not None:
            await close()

    async def __aenter__(self) -> Queue:
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        await self.aclose()


_configured_queue: Queue | None = None


def configure(
    queue_or_backend: Queue | Any,
    *,
    observer: QueueObserver | None = None,
    service: str = "",
    component: str = "",
) -> Queue:
    global _configured_queue
    if isinstance(queue_or_backend, Queue):
        _configured_queue = queue_or_backend
    else:
        _configured_queue = Queue(
            queue_or_backend,
            observer=observer,
            service=service,
            component=component,
        )
    return _configured_queue


def get_queue() -> Queue:
    if _configured_queue is None:
        raise QueueNotConfiguredError("lb_queue has not been configured")
    return _configured_queue


async def publish(
    channel: str,
    payload: Mapping[str, Any],
    *,
    event_id: str,
    producer: str,
    occurred_at: datetime | None = None,
) -> EventEnvelope:
    return await get_queue().publish(
        channel,
        payload,
        event_id=event_id,
        producer=producer,
        occurred_at=occurred_at,
    )


async def receive(
    channel: str,
    *,
    max_messages: int = 1,
    visibility_timeout: int = 600,
) -> list[ObservedDelivery]:
    return await get_queue().receive(
        channel,
        max_messages=max_messages,
        visibility_timeout=visibility_timeout,
    )


def _reset_for_tests() -> None:
    global _configured_queue
    _configured_queue = None
