"""Cloudflare Queues HTTP adapter."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import quote

from ..config import CloudflareConfig, Environment
from ..envelope import EventEnvelope
from ..errors import (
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

    async def aclose(self) -> None:
        return None
