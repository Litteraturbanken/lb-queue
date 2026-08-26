# lb-queue

`lb-queue` is Litteraturbanken's backend-neutral durable queue transport. It
keeps application and relay code on one small API while allowing the runtime
backend to be Cloudflare Queues, NATS JetStream, or an in-memory fake.

The package provides at-least-once, unordered delivery. It deliberately does
not hide broker state or deduplicate messages: producers must reuse a stable
`event_id` when retrying an uncertain publish, and consumers must make their
effects idempotent.

## Installation

In a uv-managed application, add the core package or its NATS adapter:

```bash
uv add lb-queue
uv add 'lb-queue[nats]'
```

Cloudflare support uses only the Python standard library. NATS support is an
optional dependency so producer-only Cloudflare installations do not install
`nats-py`.

## Python API

Explicit `Queue` instances are the primary API:

```python
from lb_queue import Queue
from lb_queue.backends.cloudflare import CloudflareBackend

queue = Queue(
    CloudflareBackend.from_env(),
    service="lb-nlp-pipeline",
    component="index-publisher",
)

await queue.publish(
    "index.request",
    {"run_id": run_id, "lbworkids": lbworkids},
    event_id=run_id,
    producer="lb-nlp-pipeline",
)
```

Scripts may configure one process-wide queue:

```python
import lb_queue

lb_queue.configure_from_env(
    service="lb-nlp-pipeline",
    component="svn-hook",
)
await lb_queue.publish(
    "svn.postcommit",
    payload,
    event_id=payload["run_id"],
    producer="red-svn-hook",
)
```

Calling the module-level API before configuration raises
`QueueNotConfiguredError`. Importing a backend never changes global state.

Consumers receive deliveries and must explicitly settle each one:

```python
deliveries = await queue.receive(
    "index.request",
    max_messages=4,
    visibility_timeout=600,
)

for delivery in deliveries:
    try:
        await dispatch_idempotently(delivery.envelope)
    except TemporaryDispatchFailure:
        await delivery.retry(delay_seconds=40)
    else:
        await delivery.ack()
```

`ack()` and `retry()` are terminal. A second terminal action raises
`DeliverySettledError` before contacting the backend. A failed network
settlement remains retryable by the caller.

## Stable envelope and channels

Every backend carries the same schema:

```json
{
  "schema_version": 1,
  "event_id": "idx-369469",
  "event_type": "index.request",
  "producer": "lb-nlp-pipeline",
  "occurred_at": "2026-08-26T08:40:00Z",
  "payload": {
    "run_id": "idx-369469",
    "lbworkids": ["lb1728740"]
  }
}
```

The initial logical channels are `svn.postcommit`, `index.request`,
`faksimilimport.request`, and `infra.alert`. Applications use these names;
backend-specific queue IDs and NATS subjects exist only in configuration.

Envelopes must be no larger than 127,000 UTF-8 bytes. Payloads must be JSON
objects. The package validates envelopes before publication and after receipt.

## Environment configuration

Set `LB_QUEUE_BACKEND` to `cloudflare`, `nats`, or `fake`.

Cloudflare variables:

| Variable | Meaning |
| --- | --- |
| `LB_QUEUE_CLOUDFLARE_ACCOUNT_ID` | Cloudflare account resource ID |
| `LB_QUEUE_CLOUDFLARE_API_TOKEN` | scoped Queues API token |
| `LB_QUEUE_CLOUDFLARE_CHANNELS_JSON` | logical-channel to queue-ID JSON object |
| `LB_QUEUE_HTTP_TIMEOUT` | HTTP timeout in seconds; default `10` |

An HTTP pull consumer must be enabled for every consumed queue. Consumer tokens
need both Queues read and write permissions because acknowledgement changes
queue state. Cloudflare can return JSON messages as raw JSON or base64; the
adapter validates `CF-Content-Type: json` before decoding either representation.

NATS variables:

| Variable | Meaning |
| --- | --- |
| `LB_QUEUE_NATS_URL` | NATS server URL |
| `LB_QUEUE_NATS_USERNAME` | NATS username |
| `LB_QUEUE_NATS_PASSWORD` | NATS password |
| `LB_QUEUE_NATS_CHANNELS_JSON` | logical-channel to JetStream subject JSON object |
| `LB_QUEUE_NATS_STREAM` | pre-provisioned stream used by consumers |
| `LB_QUEUE_NATS_DURABLES_JSON` | logical-channel to durable-consumer JSON object |
| `LB_QUEUE_NATS_CONNECT_TIMEOUT` | connection timeout in seconds; default `5` |

Publisher-only NATS processes may omit the stream and durable map. The adapter
never creates or mutates streams or consumers; infrastructure remains
responsible for provisioning them.

Example mappings:

```bash
export LB_QUEUE_CLOUDFLARE_CHANNELS_JSON='{"index.request":"queue-resource-id"}'
export LB_QUEUE_NATS_CHANNELS_JSON='{"index.request":"lb.index.request.red"}'
export LB_QUEUE_NATS_DURABLES_JSON='{"index.request":"lb-index-nomad-relay"}'
```

## Command-line publishing

The CLI gives shell and SVN-hook callers the same envelope and backend rules:

```bash
printf '%s\n' '{"run_id":"idx-369469","lbworkids":["lb1728740"]}' \
  | uv run python -m lb_queue publish index.request \
      --event-id idx-369469 \
      --producer lb-nlp-pipeline
```

Use `--json-file payload.json` instead of stdin when appropriate. A successful
call prints `event_id=<value>`. Exit codes are `2` for usage/configuration or
invalid input, `3` for a retryable backend failure, and `4` for a permanent
backend failure.

## Observability

Every non-empty operation writes one structured record through the `lb_queue`
standard-library logger. Empty receives use debug level. Records include the
logical channel, backend, operation, outcome, duration, service/component,
attempt, and correlation IDs when available. They never include payload bodies,
credentials, Cloudflare account or queue IDs, NATS subjects, or lease IDs.

Applications can translate the same events into their metrics stack with an
observer:

```python
class MetricsObserver:
    def record(self, observation):
        operations.labels(
            backend=observation.backend,
            channel=observation.channel,
            operation=observation.operation,
            outcome=observation.outcome,
        ).inc()


queue = Queue(
    backend,
    observer=MetricsObserver(),
    service="lb-pipeline",
    component="nomad-relay",
)
```

Observer failures are logged and never change publication, receipt, or
settlement outcomes. Metric labels must remain bounded: do not use `event_id`,
`run_id`, work IDs, raw errors, queue IDs, subjects, or lease IDs as labels.

Process-level normalized metrics:

- `lb_queue_backend_info{backend}`
- `lb_queue_operations_total{backend,channel,operation,outcome}`
- `lb_queue_operation_duration_seconds{backend,channel,operation}`
- `lb_queue_backend_errors_total{backend,channel,operation,retryable,error_type}`
- `lb_queue_delivery_attempts{backend,channel}`
- `lb_queue_last_success_timestamp_seconds{backend,channel,operation}`

Infrastructure collectors should expose:

- `lb_queue_backlog_messages{backend,channel}`
- `lb_queue_oldest_message_age_seconds{backend,channel}`
- `lb_queue_dead_letter_messages{backend,channel}`
- `lb_queue_consumer_healthy{backend,channel}`

The bounded `error_type` values are `timeout`, `rate_limited`,
`authentication`, `authorization`, `connection`, `invalid_request`,
`invalid_response`, `configuration`, and `unknown`.

Recommended initial alerts are oldest-message age over 10 minutes (warning) or
30 minutes (critical), any dead-letter message, non-zero backlog without a
successful receive or acknowledgement for 5 minutes, sustained publication
failure for 5 minutes, and immediate authentication/authorization failure.
Thresholds should be configurable per logical channel.

## Development

```bash
uv sync --dev --extra nats
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
uv build
```

`FakeBackend` is intended for application unit tests. It simulates queue state
and settlement deterministically, but does not pretend to simulate persistence,
timing, or concurrency.
