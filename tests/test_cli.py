import io
import json
import sys

import pytest

import lb_queue
from lb_queue.cli import main
from lb_queue.errors import PermanentBackendError, RetryableBackendError
from lb_queue.fake import FakeBackend


@pytest.fixture(autouse=True)
def reset_module_queue():
    lb_queue._reset_for_tests()
    yield
    lb_queue._reset_for_tests()


def publish_args(*extra):
    return [
        "publish",
        "index.request",
        "--event-id",
        "idx-1",
        "--producer",
        "tests",
        *extra,
    ]


def test_publish_from_stdin_prints_event_id(monkeypatch, capsys):
    backend = FakeBackend()
    lb_queue.configure(backend)
    monkeypatch.setattr(sys, "stdin", io.StringIO('{"run_id":"idx-1"}'))

    rc = main(publish_args())

    assert rc == 0
    assert capsys.readouterr().out == "event_id=idx-1\n"
    assert backend.published[0].envelope.payload == {"run_id": "idx-1"}


def test_publish_from_json_file(tmp_path, capsys):
    payload_file = tmp_path / "payload.json"
    payload_file.write_text(json.dumps({"lbworkids": ["lb1", "lb2"]}))
    backend = FakeBackend()
    lb_queue.configure(backend)

    rc = main(publish_args("--json-file", str(payload_file)))

    assert rc == 0
    assert backend.published[0].envelope.payload == {"lbworkids": ["lb1", "lb2"]}
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("payload", ["not-json", "[]", "null", '"text"'])
def test_publish_rejects_invalid_json_object(monkeypatch, capsys, payload):
    lb_queue.configure(FakeBackend())
    monkeypatch.setattr(sys, "stdin", io.StringIO(payload))

    rc = main(publish_args())

    assert rc == 2
    assert "JSON object" in capsys.readouterr().err


def test_publish_reports_missing_file_as_usage_failure(capsys):
    lb_queue.configure(FakeBackend())

    rc = main(publish_args("--json-file", "/definitely/missing/payload.json"))

    assert rc == 2
    assert "could not read JSON payload" in capsys.readouterr().err


def test_publish_configures_backend_from_environment(monkeypatch, capsys):
    monkeypatch.setenv("LB_QUEUE_BACKEND", "fake")
    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))

    rc = main(publish_args())

    assert rc == 0
    assert isinstance(lb_queue.get_queue().backend, FakeBackend)
    assert capsys.readouterr().out == "event_id=idx-1\n"


def test_missing_backend_configuration_returns_usage_failure(monkeypatch, capsys):
    monkeypatch.delenv("LB_QUEUE_BACKEND", raising=False)
    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))

    rc = main(publish_args())

    assert rc == 2
    assert "LB_QUEUE_BACKEND" in capsys.readouterr().err


@pytest.mark.parametrize(
    "error,exit_code",
    [
        (RetryableBackendError("temporarily unavailable"), 3),
        (PermanentBackendError("rejected"), 4),
    ],
)
def test_backend_failure_has_stable_exit_code(monkeypatch, capsys, error, exit_code):
    backend = FakeBackend()
    backend.fail_next_publish = error
    lb_queue.configure(backend)
    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))

    rc = main(publish_args())

    assert rc == exit_code
    assert str(error) in capsys.readouterr().err


def test_backend_failure_output_does_not_print_backend_or_secret(monkeypatch, capsys):
    backend = FakeBackend()
    backend.fail_next_publish = PermanentBackendError("safe failure")
    lb_queue.configure(backend)
    monkeypatch.setattr(sys, "stdin", io.StringIO('{"secret":"never-print"}'))

    rc = main(publish_args())

    captured = capsys.readouterr()
    assert rc == 4
    assert captured.err == "lb-queue: safe failure\n"
    assert "never-print" not in captured.err
    assert "FakeBackend" not in captured.err


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["publish"],
        ["publish", "index.request", "--event-id", "idx-1"],
    ],
)
def test_argparse_usage_errors_return_two(args, capsys):
    assert main(args) == 2
    assert "usage:" in capsys.readouterr().err
