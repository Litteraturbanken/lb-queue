from datetime import datetime, timedelta, timezone

import pytest

from lb_queue.envelope import EventEnvelope
from lb_queue.errors import EnvelopeValidationError, MessageTooLargeError


def valid_envelope_dict() -> dict[str, object]:
    return {
        "schema_version": 1,
        "event_id": "event-1",
        "event_type": "index.request",
        "producer": "tests",
        "occurred_at": "2026-08-26T08:40:00Z",
        "payload": {"run_id": "event-1"},
    }


def test_create_envelope_preserves_payload_and_utc_timestamp():
    envelope = EventEnvelope.create(
        event_type="index.request",
        event_id="idx-1",
        producer="test-suite",
        payload={"run_id": "idx-1", "lbworkids": ["lb1"]},
        occurred_at=datetime(2026, 8, 26, 8, 40, tzinfo=timezone.utc),
    )

    assert envelope.to_dict() == {
        "schema_version": 1,
        "event_id": "idx-1",
        "event_type": "index.request",
        "producer": "test-suite",
        "occurred_at": "2026-08-26T08:40:00Z",
        "payload": {"run_id": "idx-1", "lbworkids": ["lb1"]},
    }


def test_create_converts_offset_timestamp_to_utc():
    envelope = EventEnvelope.create(
        event_type="index.request",
        event_id="idx-1",
        producer="tests",
        payload={},
        occurred_at=datetime(
            2026,
            8,
            26,
            10,
            40,
            tzinfo=timezone(timedelta(hours=2)),
        ),
    )

    assert envelope.occurred_at == "2026-08-26T08:40:00Z"


def test_create_rejects_naive_timestamp():
    with pytest.raises(EnvelopeValidationError, match="occurred_at"):
        EventEnvelope.create(
            event_type="index.request",
            event_id="idx-1",
            producer="tests",
            payload={},
            occurred_at=datetime(2026, 8, 26, 8, 40),
        )


@pytest.mark.parametrize("field", ["event_id", "event_type", "producer"])
@pytest.mark.parametrize("value", ["", "   ", None, 3])
def test_from_dict_rejects_invalid_required_strings(field, value):
    raw = valid_envelope_dict()
    raw[field] = value

    with pytest.raises(EnvelopeValidationError, match=field):
        EventEnvelope.from_dict(raw)


@pytest.mark.parametrize("version", [0, 2, "1", True])
def test_from_dict_rejects_unsupported_schema_version(version):
    raw = valid_envelope_dict()
    raw["schema_version"] = version

    with pytest.raises(EnvelopeValidationError, match="schema_version"):
        EventEnvelope.from_dict(raw)


@pytest.mark.parametrize(
    "occurred_at",
    [
        "2026-08-26T08:40:00+00:00",
        "2026-08-26T10:40:00+02:00",
        "not-a-date",
        "",
        None,
    ],
)
def test_from_dict_requires_utc_rfc3339_timestamp_ending_in_z(occurred_at):
    raw = valid_envelope_dict()
    raw["occurred_at"] = occurred_at

    with pytest.raises(EnvelopeValidationError, match="occurred_at"):
        EventEnvelope.from_dict(raw)


@pytest.mark.parametrize("payload", [[], "payload", None, 3])
def test_from_dict_rejects_non_object_payload(payload):
    raw = valid_envelope_dict()
    raw["payload"] = payload

    with pytest.raises(EnvelopeValidationError, match="payload"):
        EventEnvelope.from_dict(raw)


def test_from_dict_rejects_missing_required_field():
    raw = valid_envelope_dict()
    del raw["producer"]

    with pytest.raises(EnvelopeValidationError, match="producer"):
        EventEnvelope.from_dict(raw)


def test_payload_is_copied_at_input_and_output_boundaries():
    payload = {"nested": {"ids": ["lb1"]}}
    envelope = EventEnvelope.create(
        event_type="index.request",
        event_id="idx-1",
        producer="tests",
        payload=payload,
    )
    payload["nested"]["ids"].append("lb2")
    exported = envelope.to_dict()
    exported["payload"]["nested"]["ids"].append("lb3")

    assert envelope.payload == {"nested": {"ids": ["lb1"]}}


def test_to_bytes_uses_stable_compact_utf8_json():
    envelope = EventEnvelope.from_dict(valid_envelope_dict())

    assert envelope.to_bytes() == (
        b'{"event_id":"event-1","event_type":"index.request",'
        b'"occurred_at":"2026-08-26T08:40:00Z",'
        b'"payload":{"run_id":"event-1"},"producer":"tests",'
        b'"schema_version":1}'
    )


def test_create_rejects_non_json_serializable_payload():
    with pytest.raises(EnvelopeValidationError, match="payload"):
        EventEnvelope.create(
            event_type="index.request",
            event_id="idx-1",
            producer="tests",
            payload={"bad": object()},
        )


def test_to_bytes_rejects_envelope_over_127000_bytes():
    envelope = EventEnvelope.create(
        event_type="index.request",
        event_id="idx-large",
        producer="tests",
        payload={"data": "x" * 127_000},
    )

    with pytest.raises(MessageTooLargeError):
        envelope.to_bytes()
