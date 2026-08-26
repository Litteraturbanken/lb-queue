"""Deterministic in-memory backend for tests and local scripts."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Deque

from .envelope import EventEnvelope
from .errors import DeliverySettledError, UnknownChannelError


@dataclass(slots=True)
class FakePublishedMessage:
    message_id: int
    channel: str
    envelope: EventEnvelope
    attempt: int = 1


@dataclass(slots=True)
class FakeDelivery:
    envelope: EventEnvelope
    attempt: int
    _backend: FakeBackend = field(repr=False)
    _message: FakePublishedMessage = field(repr=False)
    _settled: bool = field(default=False, init=False, repr=False)

    def _ensure_open(self) -> None:
        if self._settled:
            raise DeliverySettledError("delivery has already been settled")

    async def ack(self) -> None:
        self._ensure_open()
        self._backend._ack(self._message)
        self._settled = True

    async def retry(self, *, delay_seconds: int = 0) -> None:
        self._ensure_open()
        if type(delay_seconds) is not int or delay_seconds < 0:
            raise ValueError("delay_seconds must be a non-negative integer")
        self._backend._retry(self._message, delay_seconds)
        self._settled = True


class FakeBackend:
    """At-least-once queue behavior without network or sleeping."""

    name = "fake"

    def __init__(self, *, channels: set[str] | None = None) -> None:
        self.channels = None if channels is None else frozenset(channels)
        self.published: list[FakePublishedMessage] = []
        self.retry_delays: list[int] = []
        self.fail_next_publish: BaseException | None = None
        self.fail_next_receive: BaseException | None = None
        self._queues: dict[str, Deque[FakePublishedMessage]] = defaultdict(deque)
        self._in_flight: dict[int, FakePublishedMessage] = {}
        self._next_message_id = 1

    def _validate_channel(self, channel: str) -> None:
        if not isinstance(channel, str) or not channel.strip():
            raise UnknownChannelError("logical channel must be a non-empty string")
        if self.channels is not None and channel not in self.channels:
            raise UnknownChannelError(f"unknown logical channel: {channel}")

    async def publish(self, channel: str, envelope: EventEnvelope) -> None:
        self._validate_channel(channel)
        if self.fail_next_publish is not None:
            error = self.fail_next_publish
            self.fail_next_publish = None
            raise error
        message = FakePublishedMessage(
            message_id=self._next_message_id,
            channel=channel,
            envelope=envelope,
        )
        self._next_message_id += 1
        self.published.append(message)
        self._queues[channel].append(message)

    async def receive(
        self,
        channel: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int = 600,
    ) -> list[FakeDelivery]:
        self._validate_channel(channel)
        if type(max_messages) is not int or max_messages < 1:
            raise ValueError("max_messages must be a positive integer")
        if type(visibility_timeout) is not int or visibility_timeout < 1:
            raise ValueError("visibility_timeout must be a positive integer")
        if self.fail_next_receive is not None:
            error = self.fail_next_receive
            self.fail_next_receive = None
            raise error

        deliveries = []
        queue = self._queues[channel]
        while queue and len(deliveries) < max_messages:
            message = queue.popleft()
            self._in_flight[message.message_id] = message
            deliveries.append(
                FakeDelivery(
                    envelope=message.envelope,
                    attempt=message.attempt,
                    _backend=self,
                    _message=message,
                )
            )
        return deliveries

    def _ack(self, message: FakePublishedMessage) -> None:
        self._in_flight.pop(message.message_id)

    def _retry(self, message: FakePublishedMessage, delay_seconds: int) -> None:
        self._in_flight.pop(message.message_id)
        message.attempt += 1
        self.retry_delays.append(delay_seconds)
        self._queues[message.channel].append(message)

    async def aclose(self) -> None:
        return None
