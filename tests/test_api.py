from dataclasses import dataclass

import pytest

import lb_queue
from lb_queue import Queue
from lb_queue.envelope import EventEnvelope
from lb_queue.errors import (
    DeliverySettledError,
    QueueNotConfiguredError,
    RetryableBackendError,
    UnknownChannelError,
    UnsupportedOperationError,
)


class RecordingObserver:
    def __init__(self) -> None:
        self.items = []

    def record(self, observation) -> None:
        self.items.append(observation)


class RecordingPublisher:
    name = "recording"

    def __init__(self) -> None:
        self.published = []
        self.closed = False

    async def publish(self, channel, envelope) -> None:
        self.published.append((channel, envelope))

    async def aclose(self) -> None:
        self.closed = True


class FailingPublisher:
    name = "failing"

    def __init__(self, error) -> None:
        self.error = error

    async def publish(self, channel, envelope) -> None:
        raise self.error


@dataclass
class RecordingDelivery:
    envelope: EventEnvelope
    attempt: int = 1

    def __post_init__(self) -> None:
        self.actions = []

    async def ack(self) -> None:
        self.actions.append(("ack", 0))

    async def retry(self, *, delay_seconds=0) -> None:
        self.actions.append(("retry", delay_seconds))


class RecordingConsumer:
    name = "recording"

    def __init__(self, deliveries) -> None:
        self.deliveries = deliveries
        self.received = []

    async def receive(self, channel, *, max_messages=1, visibility_timeout=600):
        self.received.append((channel, max_messages, visibility_timeout))
        return self.deliveries


def make_envelope() -> EventEnvelope:
    return EventEnvelope.create(
        event_type="index.request",
        event_id="idx-1",
        producer="tests",
        payload={"run_id": "idx-1"},
    )


async def test_publish_builds_envelope_and_records_success():
    backend = RecordingPublisher()
    observer = RecordingObserver()
    queue = Queue(backend, observer=observer, service="tests", component="publisher")

    envelope = await queue.publish(
        "index.request",
        {"run_id": "idx-1"},
        event_id="idx-1",
        producer="tests",
    )

    assert backend.published == [("index.request", envelope)]
    assert envelope.event_type == "index.request"
    assert observer.items[-1].operation == "publish"
    assert observer.items[-1].outcome == "success"
    assert observer.items[-1].event_id == "idx-1"
    assert observer.items[-1].run_id == "idx-1"


async def test_publish_records_retryable_failure_without_swallowing_it():
    error = RetryableBackendError("timeout", error_type="timeout")
    observer = RecordingObserver()
    queue = Queue(FailingPublisher(error), observer=observer)

    with pytest.raises(RetryableBackendError) as exc_info:
        await queue.publish(
            "index.request", {}, event_id="idx-1", producer="tests"
        )

    assert exc_info.value is error
    assert observer.items[-1].outcome == "error"
    assert observer.items[-1].retryable is True
    assert observer.items[-1].error_type == "timeout"


async def test_publish_rejects_blank_channel_before_backend_io():
    backend = RecordingPublisher()
    queue = Queue(backend)

    with pytest.raises(UnknownChannelError):
        await queue.publish(" ", {}, event_id="idx-1", producer="tests")

    assert backend.published == []


async def test_publish_rejects_backend_without_publish_capability():
    queue = Queue(RecordingConsumer([]))

    with pytest.raises(UnsupportedOperationError):
        await queue.publish(
            "index.request", {}, event_id="idx-1", producer="tests"
        )


async def test_receive_delegates_and_wraps_deliveries():
    raw = RecordingDelivery(make_envelope(), attempt=2)
    backend = RecordingConsumer([raw])
    observer = RecordingObserver()
    queue = Queue(backend, observer=observer)

    deliveries = await queue.receive(
        "index.request", max_messages=4, visibility_timeout=90
    )

    assert backend.received == [("index.request", 4, 90)]
    assert deliveries[0].envelope.event_id == "idx-1"
    assert deliveries[0].attempt == 2
    assert observer.items[-1].operation == "receive"
    assert observer.items[-1].outcome == "success"


async def test_empty_receive_records_empty_outcome():
    observer = RecordingObserver()
    queue = Queue(RecordingConsumer([]), observer=observer)

    assert await queue.receive("index.request") == []
    assert observer.items[-1].outcome == "empty"


async def test_observed_delivery_records_ack_once():
    raw = RecordingDelivery(make_envelope(), attempt=2)
    observer = RecordingObserver()
    delivery = lb_queue.ObservedDelivery(
        raw,
        backend="recording",
        channel="index.request",
        observer=observer,
    )

    await delivery.ack()
    with pytest.raises(DeliverySettledError):
        await delivery.retry(delay_seconds=10)

    assert raw.actions == [("ack", 0)]
    assert observer.items[-1].operation == "ack"
    assert observer.items[-1].attempt == 2


async def test_failed_settlement_can_be_retried():
    class FailOnceDelivery(RecordingDelivery):
        async def ack(self) -> None:
            if not self.actions:
                self.actions.append(("failed-ack", 0))
                raise RetryableBackendError("timeout", error_type="timeout")
            await super().ack()

    raw = FailOnceDelivery(make_envelope())
    delivery = lb_queue.ObservedDelivery(
        raw, backend="recording", channel="index.request"
    )

    with pytest.raises(RetryableBackendError):
        await delivery.ack()
    await delivery.ack()

    assert raw.actions == [("failed-ack", 0), ("ack", 0)]


async def test_queue_closes_backend_and_supports_context_manager():
    backend = RecordingPublisher()

    async with Queue(backend) as queue:
        assert queue.backend is backend

    assert backend.closed is True


def test_module_api_requires_configuration():
    lb_queue._reset_for_tests()

    with pytest.raises(QueueNotConfiguredError):
        lb_queue.get_queue()


async def test_module_api_uses_explicitly_configured_backend():
    backend = RecordingPublisher()
    configured = lb_queue.configure(backend, service="tests", component="script")

    envelope = await lb_queue.publish(
        "index.request", {}, event_id="idx-1", producer="tests"
    )

    assert lb_queue.get_queue() is configured
    assert backend.published == [("index.request", envelope)]

