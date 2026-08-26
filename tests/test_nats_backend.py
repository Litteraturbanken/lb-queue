import asyncio
from dataclasses import dataclass

import pytest

from lb_queue.backends.nats import NatsBackend
from lb_queue.config import NatsConfig
from lb_queue.envelope import EventEnvelope
from lb_queue.errors import (
    DeliverySettledError,
    PermanentBackendError,
    QueueConfigurationError,
    RetryableBackendError,
    UnknownChannelError,
)


def make_envelope() -> EventEnvelope:
    return EventEnvelope.from_dict(
        {
            "schema_version": 1,
            "event_id": "idx-1",
            "event_type": "index.request",
            "producer": "tests",
            "occurred_at": "2026-08-26T08:40:00Z",
            "payload": {"run_id": "idx-1"},
        }
    )


@dataclass
class FakeMetadata:
    num_delivered: int = 1


class FakeNatsMessage:
    def __init__(self, data=None, *, num_delivered=1):
        self.data = make_envelope().to_bytes() if data is None else data
        self.metadata = FakeMetadata(num_delivered)
        self.acks = 0
        self.nak_delays = []

    async def ack(self):
        self.acks += 1

    async def nak(self, *, delay=None):
        self.nak_delays.append(delay)


class FakeSubscription:
    def __init__(self, results):
        self.results = list(results)
        self.fetches = []

    async def fetch(self, *, batch, timeout):
        self.fetches.append((batch, timeout))
        result = self.results.pop(0) if self.results else []
        if isinstance(result, BaseException):
            raise result
        return result


class FakeJetStream:
    def __init__(self, *, fetch_results=None, publish_error=None):
        self.published = []
        self.publish_error = publish_error
        self.pull_subscriptions = []
        self.subscription = FakeSubscription(fetch_results or [])

    async def publish(self, subject, payload):
        if self.publish_error is not None:
            raise self.publish_error
        self.published.append((subject, payload))
        return object()

    async def pull_subscribe(self, subject, *, durable, stream):
        self.pull_subscriptions.append((subject, durable, stream))
        return self.subscription


class FakeNatsClient:
    def __init__(self, js=None):
        self.js = js or FakeJetStream()
        self.jetstream_calls = 0
        self.drains = 0
        self.is_closed = False

    def jetstream(self):
        self.jetstream_calls += 1
        return self.js

    async def drain(self):
        self.drains += 1
        self.is_closed = True


class RecordingConnector:
    def __init__(self, client=None, error=None):
        self.client = client or FakeNatsClient()
        self.error = error
        self.calls = []

    async def __call__(self, server, **options):
        self.calls.append((server, options))
        if self.error is not None:
            raise self.error
        return self.client


def nats_config(*, stream="LB_PIPELINE_REQUESTS", durables=None):
    return NatsConfig(
        url="nats://nats.internal:4222",
        username="relay-user",
        password="secret-password",
        channels={"index.request": "lb.index.request.red"},
        stream=stream,
        durables=durables or {"index.request": "lb-index-nomad-relay"},
        connect_timeout=3.0,
    )


def make_backend(client=None, *, connector=None, config=None):
    connector = connector or RecordingConnector(client)
    return NatsBackend.from_config(
        config or nats_config(),
        connector=connector,
    ), connector


async def test_publish_lazily_connects_and_waits_for_jetstream_ack():
    client = FakeNatsClient()
    backend, connector = make_backend(client)
    envelope = make_envelope()

    assert connector.calls == []
    await backend.publish("index.request", envelope)

    assert connector.calls == [
        (
            "nats://nats.internal:4222",
            {
                "user": "relay-user",
                "password": "secret-password",
                "connect_timeout": 3.0,
                "name": "lb-queue",
            },
        )
    ]
    assert client.js.published == [("lb.index.request.red", envelope.to_bytes())]
    assert client.jetstream_calls == 1


async def test_anonymous_publisher_omits_credentials_from_connection_options():
    config = nats_config()
    config = NatsConfig(
        url=config.url,
        username=None,
        password=None,
        channels=config.channels,
        stream=None,
        connect_timeout=config.connect_timeout,
    )
    backend, connector = make_backend(config=config)

    await backend.publish("index.request", make_envelope())

    assert connector.calls == [
        (
            "nats://nats.internal:4222",
            {"connect_timeout": 3.0, "name": "lb-queue"},
        )
    ]


async def test_publish_reuses_connection_and_jetstream_context():
    client = FakeNatsClient()
    backend, connector = make_backend(client)

    await backend.publish("index.request", make_envelope())
    await backend.publish("index.request", make_envelope())

    assert len(connector.calls) == 1
    assert client.jetstream_calls == 1


async def test_publish_rejects_unknown_channel_before_connecting():
    backend, connector = make_backend()

    with pytest.raises(UnknownChannelError):
        await backend.publish("svn.postcommit", make_envelope())

    assert connector.calls == []


@pytest.mark.parametrize(
    "error,error_class,error_type",
    [
        (TimeoutError(), RetryableBackendError, "timeout"),
        (ConnectionError(), RetryableBackendError, "connection"),
        (PermissionError(), PermanentBackendError, "authorization"),
        (ValueError(), PermanentBackendError, "configuration"),
    ],
)
async def test_connect_failure_is_safely_classified(error, error_class, error_type):
    connector = RecordingConnector(error=error)
    backend, _ = make_backend(connector=connector)

    with pytest.raises(error_class) as exc_info:
        await backend.publish("index.request", make_envelope())

    assert exc_info.value.error_type == error_type
    assert "secret-password" not in str(exc_info.value)
    assert "lb.index.request.red" not in str(exc_info.value)


async def test_task_cancellation_is_not_mapped_to_backend_failure():
    connector = RecordingConnector(error=asyncio.CancelledError())
    backend, _ = make_backend(connector=connector)

    with pytest.raises(asyncio.CancelledError):
        await backend.publish("index.request", make_envelope())


async def test_receive_uses_durable_stream_and_maps_attempt():
    message = FakeNatsMessage(num_delivered=3)
    client = FakeNatsClient(FakeJetStream(fetch_results=[[message]]))
    backend, _ = make_backend(client)

    deliveries = await backend.receive(
        "index.request", max_messages=4, visibility_timeout=90
    )

    assert client.js.pull_subscriptions == [
        ("lb.index.request.red", "lb-index-nomad-relay", "LB_PIPELINE_REQUESTS")
    ]
    assert client.js.subscription.fetches == [(4, 5.0)]
    assert deliveries[0].envelope == make_envelope()
    assert deliveries[0].attempt == 3


async def test_receive_caches_pull_subscription():
    client = FakeNatsClient(FakeJetStream(fetch_results=[[], []]))
    backend, _ = make_backend(client)

    await backend.receive("index.request")
    await backend.receive("index.request")

    assert len(client.js.pull_subscriptions) == 1


async def test_receive_timeout_means_empty_pull():
    client = FakeNatsClient(FakeJetStream(fetch_results=[TimeoutError()]))
    backend, _ = make_backend(client)

    assert await backend.receive("index.request") == []


@pytest.mark.parametrize(
    "config",
    [nats_config(stream=None), nats_config(durables={"other": "durable"})],
)
async def test_receive_requires_preprovisioned_consumer_configuration(config):
    backend, connector = make_backend(config=config)

    with pytest.raises(QueueConfigurationError):
        await backend.receive("index.request")

    assert connector.calls == []


@pytest.mark.parametrize(
    "message",
    [
        FakeNatsMessage(b"not-json"),
        FakeNatsMessage(b"[]"),
        FakeNatsMessage(num_delivered=0),
    ],
)
async def test_receive_rejects_invalid_jetstream_message(message):
    client = FakeNatsClient(FakeJetStream(fetch_results=[[message]]))
    backend, _ = make_backend(client)

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.receive("index.request")

    assert exc_info.value.error_type == "invalid_response"
    assert message.acks == 1


async def test_delivery_ack_and_delayed_nak_are_terminal():
    message = FakeNatsMessage()
    client = FakeNatsClient(FakeJetStream(fetch_results=[[message], [message]]))
    backend, _ = make_backend(client)
    acknowledged = (await backend.receive("index.request"))[0]

    await acknowledged.ack()
    with pytest.raises(DeliverySettledError):
        await acknowledged.retry()

    retried = (await backend.receive("index.request"))[0]
    await retried.retry(delay_seconds=40)

    assert message.acks == 1
    assert message.nak_delays == [40]


async def test_close_drains_open_connection_once():
    client = FakeNatsClient()
    backend, _ = make_backend(client)
    await backend.publish("index.request", make_envelope())

    await backend.aclose()
    await backend.aclose()

    assert client.drains == 1


async def test_default_connector_requires_nats_extra(monkeypatch):
    import builtins

    backend = NatsBackend.from_config(nats_config())
    original_import = builtins.__import__

    def reject_nats(name, *args, **kwargs):
        if name == "nats":
            raise ImportError
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", reject_nats)

    with pytest.raises(QueueConfigurationError, match=r"lb-queue\[nats\]"):
        await backend.publish("index.request", make_envelope())
