"""Command-line entry point for non-Python queue producers."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .api import Queue, get_queue
from .config import configure_from_env
from .errors import (
    PermanentBackendError,
    QueueError,
    QueueNotConfiguredError,
    RetryableBackendError,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lb-queue")
    commands = parser.add_subparsers(dest="command", required=True)
    publish = commands.add_parser("publish", help="publish one JSON event")
    publish.add_argument("channel", help="logical queue channel")
    publish.add_argument("--event-id", required=True)
    publish.add_argument("--producer", required=True)
    publish.add_argument(
        "--json-file",
        default="-",
        metavar="PATH",
        help="read the JSON object from PATH instead of stdin",
    )
    return parser


def _read_payload(path: str) -> dict[str, Any]:
    try:
        text = sys.stdin.read() if path == "-" else Path(path).read_text()
    except OSError as error:
        raise ValueError("could not read JSON payload") from error
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError("payload must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("payload must be a JSON object")
    return payload


def _configured_queue(*, producer: str) -> Queue:
    try:
        return get_queue()
    except QueueNotConfiguredError:
        return configure_from_env(
            service=producer,
            component="lb-queue-cli",
        )


async def _publish(args, payload: dict[str, Any]) -> str:
    queue = _configured_queue(producer=args.producer)
    try:
        envelope = await queue.publish(
            args.channel,
            payload,
            event_id=args.event_id,
            producer=args.producer,
        )
        return envelope.event_id
    finally:
        await queue.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _parser().parse_args(argv)
    except SystemExit as error:
        return int(error.code)

    try:
        payload = _read_payload(args.json_file)
        event_id = asyncio.run(_publish(args, payload))
    except RetryableBackendError as error:
        print(f"lb-queue: {error}", file=sys.stderr)
        return 3
    except PermanentBackendError as error:
        print(f"lb-queue: {error}", file=sys.stderr)
        return 4
    except (QueueError, ValueError) as error:
        print(f"lb-queue: {error}", file=sys.stderr)
        return 2

    print(f"event_id={event_id}")
    return 0
