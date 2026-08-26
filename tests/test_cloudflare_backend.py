import json
from dataclasses import dataclass

import pytest

from lb_queue.backends._http import HttpConnectionError, HttpResponse, HttpTimeoutError
from lb_queue.backends.cloudflare import CloudflareBackend
from lb_queue.config import CloudflareConfig
from lb_queue.envelope import EventEnvelope
from lb_queue.errors import (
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
