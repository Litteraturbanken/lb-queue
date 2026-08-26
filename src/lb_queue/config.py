"""Environment configuration for queue backends."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from .api import Queue, configure
from .errors import QueueConfigurationError
from .observability import QueueObserver

Environment = Mapping[str, str]


def _environment(environ: Environment | None) -> Environment:
    return os.environ if environ is None else environ


def _required(env: Environment, name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise QueueConfigurationError(f"missing required configuration: {name}")
    return value


def _positive_float(env: Environment, name: str, default: float) -> float:
    raw = env.get(name, str(default)).strip()
    try:
        value = float(raw)
    except ValueError as exc:
        raise QueueConfigurationError(f"{name} must be a positive number") from exc
    if not math.isfinite(value) or value <= 0:
        raise QueueConfigurationError(f"{name} must be a positive finite number")
    return value


def _string_mapping(
    env: Environment,
    name: str,
    *,
    required: bool,
) -> Mapping[str, str]:
    raw = env.get(name, "").strip()
    if not raw:
        if required:
            raise QueueConfigurationError(f"missing required configuration: {name}")
        return MappingProxyType({})
    try:
        value = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise QueueConfigurationError(f"{name} must be a JSON object") from exc
    if not isinstance(value, dict) or (required and not value):
        raise QueueConfigurationError(
            f"{name} must be a non-empty JSON object of string mappings"
        )
    cleaned: dict[str, str] = {}
    for key, target in value.items():
        if (
            not isinstance(key, str)
            or not key.strip()
            or not isinstance(target, str)
            or not target.strip()
        ):
            raise QueueConfigurationError(
                f"{name} must contain non-empty string keys and values"
            )
        cleaned[key.strip()] = target.strip()
    return MappingProxyType(cleaned)


@dataclass(frozen=True, slots=True)
class CloudflareConfig:
    account_id: str = field(repr=False)
    api_token: str = field(repr=False)
    channels: Mapping[str, str] = field(repr=False)
    timeout: float = 10.0

    @classmethod
    def from_env(cls, environ: Environment | None = None) -> CloudflareConfig:
        env = _environment(environ)
        return cls(
            account_id=_required(env, "LB_QUEUE_CLOUDFLARE_ACCOUNT_ID"),
            api_token=_required(env, "LB_QUEUE_CLOUDFLARE_API_TOKEN"),
            channels=_string_mapping(
                env, "LB_QUEUE_CLOUDFLARE_CHANNELS_JSON", required=True
            ),
            timeout=_positive_float(env, "LB_QUEUE_HTTP_TIMEOUT", 10.0),
        )


@dataclass(frozen=True, slots=True)
class NatsConfig:
    url: str = field(repr=False)
    username: str | None = field(repr=False)
    password: str | None = field(repr=False)
    channels: Mapping[str, str] = field(repr=False)
    stream: str | None = field(default=None, repr=False)
    durables: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({}), repr=False
    )
    connect_timeout: float = 5.0

    @classmethod
    def from_env(cls, environ: Environment | None = None) -> NatsConfig:
        env = _environment(environ)
        stream = env.get("LB_QUEUE_NATS_STREAM", "").strip() or None
        username = env.get("LB_QUEUE_NATS_USERNAME", "").strip() or None
        password = env.get("LB_QUEUE_NATS_PASSWORD", "").strip() or None
        if (username is None) != (password is None):
            raise QueueConfigurationError(
                "LB_QUEUE_NATS_USERNAME and LB_QUEUE_NATS_PASSWORD must be set together"
            )
        return cls(
            url=_required(env, "LB_QUEUE_NATS_URL"),
            username=username,
            password=password,
            channels=_string_mapping(env, "LB_QUEUE_NATS_CHANNELS_JSON", required=True),
            stream=stream,
            durables=_string_mapping(
                env, "LB_QUEUE_NATS_DURABLES_JSON", required=False
            ),
            connect_timeout=_positive_float(env, "LB_QUEUE_NATS_CONNECT_TIMEOUT", 5.0),
        )


def load_backend_from_env(environ: Environment | None = None):
    env = _environment(environ)
    name = env.get("LB_QUEUE_BACKEND", "").strip().lower()
    if name == "cloudflare":
        from .backends.cloudflare import CloudflareBackend

        return CloudflareBackend.from_config(CloudflareConfig.from_env(env))
    if name == "nats":
        from .backends.nats import NatsBackend

        return NatsBackend.from_config(NatsConfig.from_env(env))
    if name == "fake":
        from .fake import FakeBackend

        return FakeBackend()
    raise QueueConfigurationError("LB_QUEUE_BACKEND must be cloudflare, nats, or fake")


def configure_from_env(
    environ: Environment | None = None,
    *,
    observer: QueueObserver | None = None,
    service: str = "",
    component: str = "",
) -> Queue:
    return configure(
        load_backend_from_env(environ),
        observer=observer,
        service=service,
        component=component,
    )
