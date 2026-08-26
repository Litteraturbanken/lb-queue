"""Cloudflare Queues HTTP adapter."""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

from ..config import CloudflareConfig, Environment
from ..envelope import EventEnvelope
from ..errors import (
    DeliverySettledError,
    EnvelopeValidationError,
    PermanentBackendError,
    RetryableBackendError,
    UnknownChannelError,
)
from ._http import (
    HttpConnectionError,
    HttpResponse,
    HttpResponseTooLargeError,
    HttpTimeoutError,
    HttpTransport,
    UrllibTransport,
)

DEFAULT_BASE_URL = "https://api.cloudflare.com/client/v4"


@dataclass(slots=True)
class CloudflareDelivery:
    envelope: EventEnvelope
    attempt: int
    _backend: CloudflareBackend = field(repr=False)
    _channel: str = field(repr=False)
    _lease_id: str = field(repr=False)
    _settled: bool = field(default=False, init=False, repr=False)

    def _ensure_open(self) -> None:
        if self._settled:
            raise DeliverySettledError("delivery has already been settled")

    async def ack(self) -> None:
        self._ensure_open()
        await self._backend._settle(
            self._channel,
            acks=[{"lease_id": self._lease_id}],
            retries=[],
        )
        self._settled = True

    async def retry(self, *, delay_seconds: int = 0) -> None:
        self._ensure_open()
        if type(delay_seconds) is not int or delay_seconds < 0:
            raise ValueError("delay_seconds must be a non-negative integer")
        await self._backend._settle(
            self._channel,
            acks=[],
            retries=[{"lease_id": self._lease_id, "delay_seconds": delay_seconds}],
        )
        self._settled = True


class CloudflareBackend:
    name = "cloudflare"

    def __init__(
        self,
        config: CloudflareConfig,
        *,
        transport: HttpTransport | None = None,
        base_url: str = DEFAULT_BASE_URL,
    ) -> None:
        self._config = config
        self._transport = transport or UrllibTransport()
        self._base_url = base_url.rstrip("/")

    @classmethod
    def from_config(
        cls,
        config: CloudflareConfig,
        *,
        transport: HttpTransport | None = None,
    ) -> CloudflareBackend:
        return cls(config, transport=transport)

    @classmethod
    def from_env(
        cls,
        environ: Environment | None = None,
        *,
        transport: HttpTransport | None = None,
    ) -> CloudflareBackend:
        return cls.from_config(CloudflareConfig.from_env(environ), transport=transport)

    def _messages_url(self, channel: str, suffix: str = "") -> str:
        try:
            queue_id = self._config.channels[channel]
        except KeyError as error:
            raise UnknownChannelError(f"unknown logical channel: {channel}") from error
        account = quote(self._config.account_id, safe="")
        queue = quote(queue_id, safe="")
        return f"{self._base_url}/accounts/{account}/queues/{queue}/messages{suffix}"

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._config.api_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    async def _post(
        self,
        channel: str,
        suffix: str,
        body: dict[str, Any],
        *,
        operation: str,
    ) -> dict[str, Any]:
        encoded = json.dumps(
            body,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        try:
            response = await asyncio.to_thread(
                self._transport.request,
                "POST",
                self._messages_url(channel, suffix),
                headers=self._headers(),
                body=encoded,
                timeout=self._config.timeout,
            )
        except HttpTimeoutError as error:
            raise RetryableBackendError(
                f"Cloudflare queue {operation} timed out", error_type="timeout"
            ) from error
        except HttpConnectionError as error:
            raise RetryableBackendError(
                f"Cloudflare queue {operation} could not connect",
                error_type="connection",
            ) from error
        except HttpResponseTooLargeError as error:
            raise PermanentBackendError(
                f"Cloudflare queue {operation} returned an oversized response",
                error_type="invalid_response",
            ) from error

        self._raise_for_status(response, operation)
        try:
            parsed = json.loads(response.body)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise PermanentBackendError(
                f"Cloudflare queue {operation} returned invalid JSON",
                error_type="invalid_response",
            ) from error
        if not isinstance(parsed, dict) or parsed.get("success") is not True:
            raise PermanentBackendError(
                f"Cloudflare queue {operation} returned an unsuccessful response",
                error_type="invalid_response",
            )
        return parsed

    @staticmethod
    def _raise_for_status(response: HttpResponse, operation: str) -> None:
        status = response.status
        if 200 <= status < 300:
            return
        message = f"Cloudflare queue {operation} failed with HTTP {status}"
        if status == 408:
            raise RetryableBackendError(message, error_type="timeout")
        if status == 429:
            raise RetryableBackendError(message, error_type="rate_limited")
        if status >= 500:
            raise RetryableBackendError(message, error_type="connection")
        if status == 401:
            raise PermanentBackendError(message, error_type="authentication")
        if status == 403:
            raise PermanentBackendError(message, error_type="authorization")
        raise PermanentBackendError(message, error_type="invalid_request")

    async def publish(self, channel: str, envelope: EventEnvelope) -> None:
        envelope.to_bytes()
        await self._post(
            channel,
            "",
            {"body": envelope.to_dict(), "content_type": "json"},
            operation="publish",
        )

    @staticmethod
    def _invalid_pull_response() -> PermanentBackendError:
        return PermanentBackendError(
            "Cloudflare queue pull returned an invalid message",
            error_type="invalid_response",
        )

    @classmethod
    def _decode_message(cls, message: Any) -> tuple[EventEnvelope, int, str]:
        if not isinstance(message, dict):
            raise cls._invalid_pull_response()
        lease_id = message.get("lease_id")
        attempts = message.get("attempts")
        metadata = message.get("metadata")
        body = message.get("body")
        if (
            not isinstance(lease_id, str)
            or not lease_id
            or type(attempts) is not int
            or attempts < 0
            or not isinstance(metadata, dict)
            or metadata.get("CF-Content-Type") != "json"
            or not isinstance(body, str)
        ):
            raise cls._invalid_pull_response()
        try:
            try:
                envelope_data = json.loads(body)
            except json.JSONDecodeError:
                decoded = base64.b64decode(body, validate=True)
                envelope_data = json.loads(decoded)
            envelope = EventEnvelope.from_dict(envelope_data)
        except (
            binascii.Error,
            UnicodeDecodeError,
            json.JSONDecodeError,
            EnvelopeValidationError,
        ) as error:
            raise cls._invalid_pull_response() from error
        return envelope, attempts + 1, lease_id

    async def receive(
        self,
        channel: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int = 600,
    ) -> list[CloudflareDelivery]:
        if type(max_messages) is not int or not 1 <= max_messages <= 100:
            raise ValueError("max_messages must be an integer from 1 through 100")
        if type(visibility_timeout) is not int or not 1 <= visibility_timeout <= 43_200:
            raise ValueError(
                "visibility_timeout must be an integer from 1 through 43200"
            )
        response = await self._post(
            channel,
            "/pull",
            {
                "batch_size": max_messages,
                "visibility_timeout_ms": visibility_timeout * 1000,
            },
            operation="pull",
        )
        result = response.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("messages"), list):
            raise self._invalid_pull_response()
        deliveries = []
        for message in result["messages"]:
            try:
                envelope, attempts, lease_id = self._decode_message(message)
            except PermanentBackendError:
                lease_id = (
                    message.get("lease_id") if isinstance(message, dict) else None
                )
                if isinstance(lease_id, str) and lease_id:
                    await self._settle(
                        channel,
                        acks=[{"lease_id": lease_id}],
                        retries=[],
                    )
                raise
            deliveries.append(
                CloudflareDelivery(
                    envelope=envelope,
                    attempt=attempts,
                    _backend=self,
                    _channel=channel,
                    _lease_id=lease_id,
                )
            )
        return deliveries

    async def _settle(
        self,
        channel: str,
        *,
        acks: list[dict[str, str]],
        retries: list[dict[str, str | int]],
    ) -> None:
        await self._post(
            channel,
            "/ack",
            {"acks": acks, "retries": retries},
            operation="settlement",
        )

    async def aclose(self) -> None:
        return None
