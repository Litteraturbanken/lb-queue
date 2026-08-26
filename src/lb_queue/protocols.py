"""Structural interfaces implemented by queue backends."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from .envelope import EventEnvelope


@runtime_checkable
class PublisherBackend(Protocol):
    name: str

    async def publish(self, channel: str, envelope: EventEnvelope) -> None: ...


@runtime_checkable
class BackendDelivery(Protocol):
    envelope: EventEnvelope
    attempt: int

    async def ack(self) -> None: ...

    async def retry(self, *, delay_seconds: int = 0) -> None: ...


@runtime_checkable
class ConsumerBackend(Protocol):
    name: str

    async def receive(
        self,
        channel: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int = 600,
    ) -> list[BackendDelivery]: ...
