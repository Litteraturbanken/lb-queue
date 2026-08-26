from collections.abc import Awaitable, Callable

import pytest

from lb_queue import Queue
from lb_queue.errors import DeliverySettledError


async def assert_backend_contract(factory: Callable[[], Awaitable[object]]) -> None:
    backend = await factory()
    queue = Queue(backend)
    await queue.publish(
        "index.request",
        {"run_id": "idx-contract"},
        event_id="idx-contract",
        producer="contract-tests",
    )

    first = (await queue.receive("index.request", max_messages=1))[0]
    assert first.envelope.event_id == "idx-contract"
    assert first.attempt == 1
    await first.retry(delay_seconds=7)

    second = (await queue.receive("index.request", max_messages=1))[0]
    assert second.envelope.event_id == "idx-contract"
    assert second.attempt == 2
    await second.ack()
    with pytest.raises(DeliverySettledError):
        await second.retry(delay_seconds=0)

    assert await queue.receive("index.request", max_messages=1) == []
    await queue.aclose()
