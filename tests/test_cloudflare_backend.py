import base64
import json
from dataclasses import dataclass

import pytest

from lb_queue.backends._http import HttpConnectionError, HttpResponse, HttpTimeoutError
from lb_queue.backends.cloudflare import CloudflareBackend
from lb_queue.config import CloudflareConfig
from lb_queue.envelope import EventEnvelope
from lb_queue.errors import (
    DeliverySettledError,
    PermanentBackendError,
    RetryableBackendError,
    UnknownChannelError,
)


@dataclass(frozen=True)
class RecordedRequest:
    method: str
    url: str
    headers: dict[str, str]
    body: bytes
    timeout: float


class RecordingHttpTransport:
    def __init__(self, result):
        self.result = result
        self.requests = []

    def request(self, method, url, *, headers, body, timeout):
        self.requests.append(RecordedRequest(method, url, headers, body, timeout))
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class SequenceHttpTransport:
    def __init__(self, results):
        self.results = list(results)
        self.requests = []

    def request(self, method, url, *, headers, body, timeout):
        self.requests.append(RecordedRequest(method, url, headers, body, timeout))
        result = self.results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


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


def make_backend(transport, *, channels=None) -> CloudflareBackend:
    return CloudflareBackend.from_config(
        CloudflareConfig(
            account_id="account/id",
            api_token="token-secret",
            channels=channels or {"index.request": "queue/id"},
            timeout=4.5,
        ),
        transport=transport,
    )


def json_response(result: dict, *, status: int = 200) -> HttpResponse:
    return HttpResponse(
        status,
        json.dumps({"success": True, "result": result}).encode(),
    )


def pulled_message(*, lease_id="lease-secret", attempts=2, envelope=None):
    encoded = base64.b64encode((envelope or make_envelope()).to_bytes()).decode()
    return {
        "id": "ephemeral-message-id",
        "attempts": attempts,
        "body": encoded,
        "lease_id": lease_id,
        "metadata": {"CF-Content-Type": "json"},
        "timestamp_ms": 1787733600000,
    }


def live_raw_json_message(*, lease_id="lease-secret", attempts=0, envelope=None):
    return {
        "id": "ephemeral-message-id",
        "attempts": attempts,
        "body": (envelope or make_envelope()).to_bytes().decode(),
        "lease_id": lease_id,
        "metadata": {
            "CF-Content-Type": "json",
            "CF-msg-delay-secs": "0",
            "CF-sourceMessageSource": "api",
        },
        "timestamp_ms": 1787733600000,
    }


async def test_publish_posts_json_envelope_to_mapped_queue():
    transport = RecordingHttpTransport(HttpResponse(200, b'{"success":true}'))
    backend = make_backend(transport)
    envelope = make_envelope()

    await backend.publish("index.request", envelope)

    request = transport.requests[0]
    assert request.method == "POST"
    assert request.url == (
        "https://api.cloudflare.com/client/v4/accounts/account%2Fid/"
        "queues/queue%2Fid/messages"
    )
    assert request.headers == {
        "Authorization": "Bearer token-secret",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    assert json.loads(request.body) == {
        "body": envelope.to_dict(),
        "content_type": "json",
    }
    assert request.timeout == 4.5


async def test_publish_rejects_unknown_channel_before_http():
    transport = RecordingHttpTransport(HttpResponse(200, b'{"success":true}'))
    backend = make_backend(transport)

    with pytest.raises(UnknownChannelError):
        await backend.publish("svn.postcommit", make_envelope())

    assert transport.requests == []


@pytest.mark.parametrize(
    "status,error_type",
    [(408, "timeout"), (429, "rate_limited"), (500, "connection"), (503, "connection")],
)
async def test_publish_classifies_retryable_statuses(status, error_type):
    backend = make_backend(RecordingHttpTransport(HttpResponse(status, b"{}")))

    with pytest.raises(RetryableBackendError) as exc_info:
        await backend.publish("index.request", make_envelope())

    assert exc_info.value.error_type == error_type


@pytest.mark.parametrize(
    "status,error_type",
    [
        (400, "invalid_request"),
        (401, "authentication"),
        (403, "authorization"),
        (404, "invalid_request"),
    ],
)
async def test_publish_classifies_permanent_statuses(status, error_type):
    backend = make_backend(RecordingHttpTransport(HttpResponse(status, b"{}")))

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.publish("index.request", make_envelope())

    assert exc_info.value.error_type == error_type


@pytest.mark.parametrize("body", [b"not-json", b"[]", b'{"success":false}', b"{}"])
async def test_publish_rejects_invalid_success_response(body):
    backend = make_backend(RecordingHttpTransport(HttpResponse(200, body)))

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.publish("index.request", make_envelope())

    assert exc_info.value.error_type == "invalid_response"


@pytest.mark.parametrize(
    "transport_error,error_type",
    [
        (HttpTimeoutError(), "timeout"),
        (HttpConnectionError(), "connection"),
    ],
)
async def test_publish_classifies_transport_failure(transport_error, error_type):
    backend = make_backend(RecordingHttpTransport(transport_error))

    with pytest.raises(RetryableBackendError) as exc_info:
        await backend.publish("index.request", make_envelope())

    assert exc_info.value.error_type == error_type


async def test_backend_error_never_contains_backend_identifiers_or_token():
    backend = make_backend(
        RecordingHttpTransport(HttpResponse(403, b"queue/id token-secret"))
    )

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.publish("index.request", make_envelope())

    message = str(exc_info.value)
    assert "token-secret" not in message
    assert "account/id" not in message
    assert "queue/id" not in message


def test_from_env_reads_cloudflare_configuration_without_side_effects():
    backend = CloudflareBackend.from_env(
        {
            "LB_QUEUE_CLOUDFLARE_ACCOUNT_ID": "account",
            "LB_QUEUE_CLOUDFLARE_API_TOKEN": "token",
            "LB_QUEUE_CLOUDFLARE_CHANNELS_JSON": '{"index.request":"queue"}',
        },
        transport=RecordingHttpTransport(HttpResponse(200, b'{"success":true}')),
    )

    assert backend.name == "cloudflare"


async def test_receive_decodes_base64_json_message_and_pull_options():
    transport = SequenceHttpTransport(
        [json_response({"message_backlog_count": 1, "messages": [pulled_message()]})]
    )
    backend = make_backend(transport)

    deliveries = await backend.receive(
        "index.request", max_messages=1, visibility_timeout=600
    )

    assert deliveries[0].envelope == make_envelope()
    assert deliveries[0].attempt == 3
    assert json.loads(transport.requests[0].body) == {
        "batch_size": 1,
        "visibility_timeout_ms": 600_000,
    }
    assert transport.requests[0].url.endswith("/messages/pull")


async def test_receive_decodes_live_raw_json_and_normalizes_first_attempt():
    transport = SequenceHttpTransport(
        [
            json_response(
                {"message_backlog_count": 1, "messages": [live_raw_json_message()]}
            ),
            json_response({"ackCount": 1, "retryCount": 0, "warnings": {}}),
        ]
    )
    backend = make_backend(transport)

    deliveries = await backend.receive("index.request")

    assert deliveries[0].envelope == make_envelope()
    assert deliveries[0].attempt == 1


async def test_receive_returns_empty_list_for_empty_pull():
    backend = make_backend(
        RecordingHttpTransport(
            json_response({"message_backlog_count": 0, "messages": []})
        )
    )

    assert await backend.receive("index.request") == []


@pytest.mark.parametrize("max_messages", [0, 101, True])
async def test_receive_rejects_invalid_batch_size_before_http(max_messages):
    transport = RecordingHttpTransport(json_response({"messages": []}))
    backend = make_backend(transport)

    with pytest.raises(ValueError, match="max_messages"):
        await backend.receive("index.request", max_messages=max_messages)

    assert transport.requests == []


@pytest.mark.parametrize("visibility_timeout", [0, 43_201, True])
async def test_receive_rejects_invalid_visibility_timeout_before_http(
    visibility_timeout,
):
    transport = RecordingHttpTransport(json_response({"messages": []}))
    backend = make_backend(transport)

    with pytest.raises(ValueError, match="visibility_timeout"):
        await backend.receive("index.request", visibility_timeout=visibility_timeout)

    assert transport.requests == []


@pytest.mark.parametrize(
    "mutation",
    [
        lambda message: message.pop("lease_id"),
        lambda message: message.update(lease_id=""),
        lambda message: message.update(attempts=-1),
        lambda message: message.update(body="not-base64"),
        lambda message: message.update(metadata={"CF-Content-Type": "text"}),
    ],
)
async def test_receive_rejects_invalid_message_without_exposing_it(mutation):
    message = pulled_message()
    mutation(message)
    backend = make_backend(
        RecordingHttpTransport(json_response({"messages": [message]}))
    )

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.receive("index.request")

    assert exc_info.value.error_type == "invalid_response"
    assert "lease-secret" not in str(exc_info.value)


async def test_receive_acknowledges_invalid_envelope_to_prevent_poison_loop():
    message = pulled_message()
    message["body"] = base64.b64encode(b'{"schema_version":2}').decode()
    transport = SequenceHttpTransport(
        [
            json_response({"messages": [message]}),
            json_response({"ackCount": 1, "retryCount": 0, "warnings": {}}),
        ]
    )
    backend = make_backend(transport)

    with pytest.raises(PermanentBackendError):
        await backend.receive("index.request")

    assert json.loads(transport.requests[1].body) == {
        "acks": [{"lease_id": "lease-secret"}],
        "retries": [],
    }


@pytest.mark.parametrize(
    "result",
    [None, [], {}, {"messages": None}, {"messages": [{}]}],
)
async def test_receive_rejects_malformed_result(result):
    response = HttpResponse(
        200,
        json.dumps({"success": True, "result": result}).encode(),
    )
    backend = make_backend(RecordingHttpTransport(response))

    with pytest.raises(PermanentBackendError) as exc_info:
        await backend.receive("index.request")

    assert exc_info.value.error_type == "invalid_response"


async def test_ack_posts_lease_and_is_terminal_without_logging_lease(caplog):
    transport = SequenceHttpTransport(
        [
            json_response({"messages": [pulled_message()]}),
            json_response({"ackCount": 1, "retryCount": 0, "warnings": {}}),
        ]
    )
    backend = make_backend(transport)
    delivery = (await backend.receive("index.request"))[0]

    await delivery.ack()

    assert json.loads(transport.requests[1].body) == {
        "acks": [{"lease_id": "lease-secret"}],
        "retries": [],
    }
    assert transport.requests[1].url.endswith("/messages/ack")
    assert "lease-secret" not in caplog.text
    assert "lease-secret" not in repr(delivery)
    with pytest.raises(DeliverySettledError):
        await delivery.ack()


async def test_retry_posts_lease_and_delay():
    transport = SequenceHttpTransport(
        [
            json_response({"messages": [pulled_message()]}),
            json_response({"ackCount": 0, "retryCount": 1, "warnings": {}}),
        ]
    )
    backend = make_backend(transport)
    delivery = (await backend.receive("index.request"))[0]

    await delivery.retry(delay_seconds=40)

    assert json.loads(transport.requests[1].body) == {
        "acks": [],
        "retries": [{"lease_id": "lease-secret", "delay_seconds": 40}],
    }


async def test_failed_settlement_remains_retryable():
    transport = SequenceHttpTransport(
        [
            json_response({"messages": [pulled_message()]}),
            HttpResponse(503, b"{}"),
            json_response({"ackCount": 1, "retryCount": 0, "warnings": {}}),
        ]
    )
    backend = make_backend(transport)
    delivery = (await backend.receive("index.request"))[0]

    with pytest.raises(RetryableBackendError):
        await delivery.ack()
    await delivery.ack()

    assert len(transport.requests) == 3
