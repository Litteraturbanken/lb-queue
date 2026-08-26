"""NATS JetStream adapter for the backend-neutral queue API."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from ..config import Environment, NatsConfig
from ..envelope import EventEnvelope
from ..errors import (
    DeliverySettledError,
    EnvelopeValidationError,
    PermanentBackendError,
    QueueConfigurationError,
    RetryableBackendError,
    UnknownChannelError,
)

Connector = Callable[..., Awaitable[Any]]


async def _default_connector(server: str, **options):
    try:
        import nats
    except ImportError as error:
        raise QueueConfigurationError(
            "NATS backend requires the lb-queue[nats] optional dependency"
        ) from error
    return await nats.connect(server, **options)


def _mapped_error(error: BaseException, operation: str):
    if isinstance(error, (RetryableBackendError, PermanentBackendError)):
        return error
    name = type(error).__name__.lower()
    message = f"NATS queue {operation} failed"
    if isinstance(error, TimeoutError) or "timeout" in name:
        return RetryableBackendError(message, error_type="timeout")
    if isinstance(error, PermissionError) or "authorization" in name:
        return PermanentBackendError(message, error_type="authorization")
    if "authentication" in name or "invalidusercredentials" in name:
        return PermanentBackendError(message, error_type="authentication")
    if isinstance(error, (ConnectionError, OSError)) or any(
        marker in name for marker in ("noserver", "connectionclosed", "staleconnection")
    ):
        return RetryableBackendError(message, error_type="connection")
    if isinstance(error, ValueError) or any(
        marker in name for marker in ("badsubject", "badsubscription", "apierror")
    ):
        return PermanentBackendError(message, error_type="configuration")
    return PermanentBackendError(message, error_type="unknown")


@dataclass(slots=True)
class NatsDelivery:
    envelope: EventEnvelope
    attempt: int
    _backend: NatsBackend = field(repr=False)
    _message: Any = field(repr=False)
    _settled: bool = field(default=False, init=False, repr=False)

    def _ensure_open(self) -> None:
        if self._settled:
            raise DeliverySettledError("delivery has already been settled")

    async def ack(self) -> None:
        self._ensure_open()
        await self._backend._ack(self._message)
        self._settled = True

    async def retry(self, *, delay_seconds: int = 0) -> None:
        self._ensure_open()
        if type(delay_seconds) is not int or delay_seconds < 0:
            raise ValueError("delay_seconds must be a non-negative integer")
        await self._backend._retry(self._message, delay_seconds)
        self._settled = True


class NatsBackend:
    name = "nats"

    def __init__(
        self,
        config: NatsConfig,
        *,
        connector: Connector | None = None,
    ) -> None:
        self._config = config
        self._connector = connector or _default_connector
        self._client = None
        self._jetstream = None
        self._subscriptions: dict[str, Any] = {}
        self._connection_lock = asyncio.Lock()

    @classmethod
    def from_config(
        cls,
        config: NatsConfig,
        *,
        connector: Connector | None = None,
    ) -> NatsBackend:
        return cls(config, connector=connector)

    @classmethod
    def from_env(
        cls,
        environ: Environment | None = None,
        *,
        connector: Connector | None = None,
    ) -> NatsBackend:
        return cls.from_config(NatsConfig.from_env(environ), connector=connector)

    def _subject(self, channel: str) -> str:
        try:
            return self._config.channels[channel]
        except KeyError as error:
            raise UnknownChannelError(f"unknown logical channel: {channel}") from error

    async def _ensure_connected(self):
        if self._jetstream is not None:
            return self._jetstream
        async with self._connection_lock:
            if self._jetstream is not None:
                return self._jetstream
            try:
                options = {
                    "connect_timeout": self._config.connect_timeout,
                    "name": "lb-queue",
                }
                if self._config.username is not None:
                    options["user"] = self._config.username
                if self._config.password is not None:
                    options["password"] = self._config.password
                client = await self._connector(self._config.url, **options)
                jetstream = client.jetstream()
            except QueueConfigurationError:
                raise
            except Exception as error:
                raise _mapped_error(error, "connection") from error
            self._client = client
            self._jetstream = jetstream
            return jetstream

    async def publish(self, channel: str, envelope: EventEnvelope) -> None:
        subject = self._subject(channel)
        jetstream = await self._ensure_connected()
        try:
            await jetstream.publish(subject, envelope.to_bytes())
        except Exception as error:
            raise _mapped_error(error, "publish") from error

    def _consumer_names(self, channel: str) -> tuple[str, str]:
        if not self._config.stream:
            raise QueueConfigurationError(
                "LB_QUEUE_NATS_STREAM is required for queue consumption"
            )
        try:
            durable = self._config.durables[channel]
        except KeyError as error:
            raise QueueConfigurationError(
                "LB_QUEUE_NATS_DURABLES_JSON lacks the requested logical channel"
            ) from error
        return self._config.stream, durable

    async def _subscription(self, channel: str):
        existing = self._subscriptions.get(channel)
        if existing is not None:
            return existing
        subject = self._subject(channel)
        stream, durable = self._consumer_names(channel)
        jetstream = await self._ensure_connected()
        try:
            subscription = await jetstream.pull_subscribe(
                subject,
                durable=durable,
                stream=stream,
            )
        except Exception as error:
            raise _mapped_error(error, "consumer setup") from error
        self._subscriptions[channel] = subscription
        return subscription

    @staticmethod
    def _delivery(message: Any) -> tuple[EventEnvelope, int]:
        try:
            data = json.loads(message.data)
            envelope = EventEnvelope.from_dict(data)
            attempt = message.metadata.num_delivered
        except (
            AttributeError,
            TypeError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            EnvelopeValidationError,
        ) as error:
            raise PermanentBackendError(
                "NATS queue receive returned an invalid message",
                error_type="invalid_response",
            ) from error
        if type(attempt) is not int or attempt < 1:
            raise PermanentBackendError(
                "NATS queue receive returned invalid delivery metadata",
                error_type="invalid_response",
            )
        return envelope, attempt

    async def receive(
        self,
        channel: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int = 600,
    ) -> list[NatsDelivery]:
        if type(max_messages) is not int or max_messages < 1:
            raise ValueError("max_messages must be a positive integer")
        if type(visibility_timeout) is not int or visibility_timeout < 1:
            raise ValueError("visibility_timeout must be a positive integer")
        subscription = await self._subscription(channel)
        try:
            messages = await subscription.fetch(
                batch=max_messages,
                timeout=min(float(visibility_timeout), 5.0),
            )
        except Exception as error:
            mapped = _mapped_error(error, "receive")
            if (
                isinstance(mapped, RetryableBackendError)
                and mapped.error_type == "timeout"
            ):
                return []
            raise mapped from error
        deliveries = []
        for message in messages:
            try:
                envelope, attempt = self._delivery(message)
            except PermanentBackendError:
                await self._ack(message)
                raise
            deliveries.append(
                NatsDelivery(
                    envelope=envelope,
                    attempt=attempt,
                    _backend=self,
                    _message=message,
                )
            )
        return deliveries

    async def _ack(self, message: Any) -> None:
        try:
            await message.ack()
        except Exception as error:
            raise _mapped_error(error, "acknowledgement") from error

    async def _retry(self, message: Any, delay_seconds: int) -> None:
        try:
            await message.nak(delay=delay_seconds)
        except Exception as error:
            raise _mapped_error(error, "retry") from error

    async def aclose(self) -> None:
        client = self._client
        if client is None:
            return
        if getattr(client, "is_closed", False):
            self._clear_connection()
            return
        try:
            await client.drain()
        except Exception as error:
            if "connectionclosed" not in type(error).__name__.lower():
                raise _mapped_error(error, "shutdown") from error
        finally:
            self._clear_connection()

    def _clear_connection(self) -> None:
        self._client = None
        self._jetstream = None
        self._subscriptions.clear()
