import logging

from lb_queue import Queue

from test_api import RecordingObserver, RecordingPublisher


async def test_successful_publish_emits_structured_safe_log(caplog):
    queue = Queue(
        RecordingPublisher(),
        service="nlp",
        component="publisher",
    )
    payload = {"run_id": "idx-1", "credential": "never-log-this"}

    with caplog.at_level(logging.INFO, logger="lb_queue"):
        await queue.publish(
            "index.request", payload, event_id="idx-1", producer="tests"
        )

    record = caplog.records[-1]
    assert record.name == "lb_queue"
    assert record.event == "queue.publish.succeeded"
    assert record.backend == "recording"
    assert record.channel == "index.request"
    assert record.operation == "publish"
    assert record.outcome == "success"
    assert record.event_id == "idx-1"
    assert record.run_id == "idx-1"
    assert record.service == "nlp"
    assert record.component == "publisher"
    assert "never-log-this" not in caplog.text


async def test_empty_receive_is_logged_at_debug(caplog):
    from test_api import RecordingConsumer

    queue = Queue(RecordingConsumer([]))

    with caplog.at_level(logging.DEBUG, logger="lb_queue"):
        await queue.receive("index.request")

    assert caplog.records[-1].event == "queue.receive.empty"
    assert caplog.records[-1].levelno == logging.DEBUG


async def test_observer_exception_does_not_change_publish_success(caplog):
    class BrokenObserver:
        def record(self, observation) -> None:
            raise RuntimeError("observer-secret")

    backend = RecordingPublisher()
    queue = Queue(backend, observer=BrokenObserver())

    with caplog.at_level(logging.ERROR, logger="lb_queue"):
        envelope = await queue.publish(
            "index.request", {}, event_id="idx-1", producer="tests"
        )

    assert backend.published == [("index.request", envelope)]
    assert any(record.event == "queue.observer.failed" for record in caplog.records)
    assert "observer-secret" not in caplog.text


async def test_observer_exception_does_not_change_acknowledgement(caplog):
    from test_api import RecordingConsumer, RecordingDelivery, make_envelope

    class BrokenObserver:
        def record(self, observation) -> None:
            raise RuntimeError("observer-secret")

    raw = RecordingDelivery(make_envelope())
    queue = Queue(RecordingConsumer([raw]), observer=BrokenObserver())

    with caplog.at_level(logging.ERROR, logger="lb_queue"):
        delivery = (await queue.receive("index.request"))[0]
        await delivery.ack()

    assert raw.actions == [("ack", 0)]
    assert "observer-secret" not in caplog.text


def test_observation_normalizes_unbounded_error_type():
    from lb_queue.observability import QueueObservation

    observation = QueueObservation.create(
        backend="recording",
        channel="index.request",
        operation="publish",
        outcome="error",
        duration_ms=1.0,
        error_type="SomeDynamicExceptionName",
    )

    assert observation.error_type == "unknown"
