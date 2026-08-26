"""Stable, backend-neutral event envelope."""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .errors import EnvelopeValidationError, MessageTooLargeError

SCHEMA_VERSION = 1
MAX_ENVELOPE_BYTES = 127_000


def _required_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EnvelopeValidationError(f"{field} must be a non-empty string")
    return value


def _utc_timestamp(value: Any) -> str:
    if not isinstance(value, str) or not value.endswith("Z") or "T" not in value:
        raise EnvelopeValidationError(
            "occurred_at must be a UTC RFC 3339 timestamp ending in Z"
        )
    try:
        parsed = datetime.fromisoformat(f"{value[:-1]}+00:00")
    except ValueError as exc:
        raise EnvelopeValidationError(
            "occurred_at must be a UTC RFC 3339 timestamp ending in Z"
        ) from exc
    if parsed.utcoffset() != UTC.utcoffset(parsed):
        raise EnvelopeValidationError(
            "occurred_at must be a UTC RFC 3339 timestamp ending in Z"
        )
    return value


def _copy_payload(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise EnvelopeValidationError("payload must be a JSON object")
    if any(not isinstance(key, str) for key in value):
        raise EnvelopeValidationError("payload object keys must be strings")
    try:
        serialized = json.dumps(value, ensure_ascii=False, allow_nan=False)
        copied = json.loads(serialized)
    except (TypeError, ValueError, RecursionError) as exc:
        raise EnvelopeValidationError("payload must contain only JSON values") from exc
    if not isinstance(copied, dict):  # pragma: no cover - guarded by Mapping above
        raise EnvelopeValidationError("payload must be a JSON object")
    return copied


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    """Versioned JSON message shared by every queue backend."""

    schema_version: int
    event_id: str
    event_type: str
    producer: str
    occurred_at: str
    payload: dict[str, Any]

    @classmethod
    def create(
        cls,
        *,
        event_type: str,
        event_id: str,
        producer: str,
        payload: Mapping[str, Any],
        occurred_at: datetime | None = None,
    ) -> EventEnvelope:
        timestamp = datetime.now(UTC) if occurred_at is None else occurred_at
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise EnvelopeValidationError("occurred_at must include a timezone")
        timestamp_text = timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z")
        return cls.from_dict(
            {
                "schema_version": SCHEMA_VERSION,
                "event_id": event_id,
                "event_type": event_type,
                "producer": producer,
                "occurred_at": timestamp_text,
                "payload": payload,
            }
        )

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> EventEnvelope:
        if not isinstance(value, Mapping):
            raise EnvelopeValidationError("envelope must be a JSON object")

        version = value.get("schema_version")
        if type(version) is not int or version != SCHEMA_VERSION:
            raise EnvelopeValidationError("schema_version must be the integer 1")

        return cls(
            schema_version=version,
            event_id=_required_string(value.get("event_id"), "event_id"),
            event_type=_required_string(value.get("event_type"), "event_type"),
            producer=_required_string(value.get("producer"), "producer"),
            occurred_at=_utc_timestamp(value.get("occurred_at")),
            payload=_copy_payload(value.get("payload")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "event_type": self.event_type,
            "producer": self.producer,
            "occurred_at": self.occurred_at,
            "payload": copy.deepcopy(self.payload),
        }

    def to_bytes(self) -> bytes:
        try:
            serialized = json.dumps(
                self.to_dict(),
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            raise EnvelopeValidationError(
                "envelope must contain only JSON values"
            ) from exc
        if len(serialized) > MAX_ENVELOPE_BYTES:
            raise MessageTooLargeError(
                f"serialized envelope exceeds {MAX_ENVELOPE_BYTES} bytes"
            )
        return serialized
