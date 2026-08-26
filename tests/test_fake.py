import pytest
from contract import assert_backend_contract

from lb_queue import Queue
from lb_queue.envelope import EventEnvelope
from lb_queue.errors import (
    DeliverySettledError,
    RetryableBackendError,
    UnknownChannelError,
)
from lb_queue.fake import FakeBackend


async def test_fake_backend_round_trip_and_ack():
    backend = FakeBackend()
    queue = Queue(backend)
    await queue.publish(
        "index.request",
        {"run_id": "idx-1"},
        event_id="idx-1",
        producer="tests",
    )

    deliveries = await queue.receive("index.request", max_messages=1)

    assert [item.envelope.event_id for item in deliveries] == ["idx-1"]
    await deliveries[0].ack()
    assert await queue.receive("index.request") == []


async def test_fake_backend_preserves_order_within_each_channel():
    backend = FakeBackend()
    queue = Queue(backend)
    for channel, event_id in [
        ("index.request", "idx-1"),
        ("svn.postcommit", "svn-1"),
        ("index.request", "idx-2"),
    ]:
        await queue.publish(channel, {}, event_id=event_id, producer="tests")

    indexed = await queue.receive("index.request", max_messages=2)
    svn = await queue.receive("svn.postcommit", max_messages=2)

    assert [delivery.envelope.event_id for delivery in indexed] == ["idx-1", "idx-2"]
    assert [delivery.envelope.event_id for delivery in svn] == ["svn-1"]


async def test_fake_receive_honors_batch_limit_and_keeps_remainder():
    backend = FakeBackend()
    queue = Queue(backend)
    for number in range(3):
        await queue.publish(
            "index.request", {}, event_id=f"idx-{number}", producer="tests"
        )

    first = await queue.receive("index.request", max_messages=2)
    second = await queue.receive("index.request", max_messages=2)

    assert len(first) == 2
    assert [item.envelope.event_id for item in second] == ["idx-2"]


async def test_fake_retry_increments_attempt_and_records_delay():
    backend = FakeBackend()
    queue = Queue(backend)
    await queue.publish("index.request", {}, event_id="idx-1", producer="tests")
    first = (await queue.receive("index.request"))[0]

    await first.retry(delay_seconds=40)
    second = (await queue.receive("index.request"))[0]

    assert second.attempt == 2
    assert backend.retry_delays == [40]


async def test_fake_can_inject_one_publish_failure():
    backend = FakeBackend()
    error = RetryableBackendError("unavailable", error_type="connection")
    backend.fail_next_publish = error
    queue = Queue(backend)

    with pytest.raises(RetryableBackendError) as exc_info:
        await queue.publish("index.request", {}, event_id="idx-1", producer="tests")
    await queue.publish("index.request", {}, event_id="idx-1", producer="tests")

    assert exc_info.value is error
    assert len(backend.published) == 1


async def test_fake_can_inject_one_receive_failure():
    backend = FakeBackend()
    error = RetryableBackendError("unavailable", error_type="connection")
    backend.fail_next_receive = error
    queue = Queue(backend)

    with pytest.raises(RetryableBackendError) as exc_info:
        await queue.receive("index.request")

    assert exc_info.value is error
    assert await queue.receive("index.request") == []


@pytest.mark.parametrize("max_messages", [0, -1, True])
async def test_fake_rejects_invalid_batch_limit(max_messages):
    backend = FakeBackend()

    with pytest.raises(ValueError, match="max_messages"):
        await backend.receive("index.request", max_messages=max_messages)


async def test_raw_fake_delivery_rejects_double_settlement():
    backend = FakeBackend()
    envelope = EventEnvelope.create(
        event_type="index.request",
        event_id="idx-1",
        producer="tests",
        payload={},
    )
    await backend.publish("index.request", envelope)
    delivery = (await backend.receive("index.request"))[0]

    await delivery.ack()
    with pytest.raises(DeliverySettledError):
        await delivery.ack()


async def test_fake_backend_can_restrict_logical_channels():
    backend = FakeBackend(channels={"index.request"})

    with pytest.raises(UnknownChannelError):
        await backend.publish(
            "svn.postcommit",
            EventEnvelope.create(
                event_type="svn.postcommit",
                event_id="svn-1",
                producer="tests",
                payload={},
            ),
        )


async def test_fake_backend_satisfies_reusable_contract():
    async def factory():
        return FakeBackend()

    await assert_backend_contract(factory)
