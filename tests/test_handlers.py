# -*- coding: utf-8 -*-

import logging
import os
import threading
import time
from queue import Queue

import pytest
import requests

from logging_loki import LokiLogger, LokiQueueHandler
from logging_loki.emitter import LokiEmitter, LokiPushError
from logging_loki.handlers import LokiHandler

emitter_url: str = "https://example.net/loki/api/v1/push/"


class FakeSession:
    """Records every push instead of talking to Loki."""

    def __init__(self, status_code: int = 204, exc: Exception = None):
        self.status_code = status_code
        self.exc = exc
        self.posts = []
        self.closed = False
        self.auth = None
        self.verify = None

    def post(self, url, json=None, headers=None, timeout=None):
        self.posts.append({
            "url": url,
            "streams": json["streams"],
            "timeout": timeout,
            "thread": threading.current_thread().name,
        })
        if self.exc is not None:
            raise self.exc
        response = requests.Response()
        response.status_code = self.status_code
        return response

    def close(self):
        self.closed = True


def use_session(monkeypatch, **kwargs) -> FakeSession:
    """Make every emitter created from here on use one fake session."""
    session = FakeSession(**kwargs)
    monkeypatch.setattr(LokiEmitter, "session_class", staticmethod(lambda: session))
    return session


@pytest.fixture()
def session(monkeypatch) -> FakeSession:
    return use_session(monkeypatch)


def create_record(msg: str = "Test") -> logging.LogRecord:
    return logging.Logger(__name__).makeRecord(
        name="test", level=logging.INFO, fn="", lno=0, msg=msg, args=None, exc_info=None,
    )


def wait_for(predicate, timeout: float = 5) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


def test_timeout_is_passed_to_requests(session):
    LokiEmitter(url=emitter_url, timeout=(1, 3))(create_record(), "")

    assert session.posts[0]["timeout"] == (1, 3)


def test_push_is_never_made_without_a_timeout(session):
    LokiEmitter(url=emitter_url)(create_record(), "")

    assert session.posts[0]["timeout"] is not None


def test_push_error_carries_the_status_code(monkeypatch):
    use_session(monkeypatch, status_code=429)

    with pytest.raises(LokiPushError) as excinfo:
        LokiEmitter(url=emitter_url)(create_record(), "")

    assert excinfo.value.status_code == 429
    assert isinstance(excinfo.value, ValueError)


def test_rejected_push_keeps_the_session_open(monkeypatch):
    """A 429 is backpressure: reconnecting per log record is far more expensive."""
    session = use_session(monkeypatch, status_code=429)
    handler = LokiHandler(url=emitter_url)

    for _ in range(3):
        handler.emit(create_record())

    assert len(session.posts) == 3
    assert not session.closed
    assert handler.emitter._session is session  # noqa: WPS437


def test_transport_error_closes_the_session(monkeypatch):
    session = use_session(monkeypatch, exc=requests.ConnectionError("no route"))
    handler = LokiHandler(url=emitter_url)

    handler.emit(create_record())

    assert session.closed
    assert handler.emitter._session is None  # noqa: WPS437


def test_queue_handler_pushes_off_the_calling_thread(session):
    handler = LokiQueueHandler(Queue(-1), url=emitter_url)
    logger = logging.Logger("off_thread")
    logger.addHandler(handler)

    logger.info("Test")
    handler.close()  # drains the queue

    assert len(session.posts) == 1
    assert session.posts[0]["thread"] != threading.current_thread().name


def test_batched_records_are_pushed_in_a_single_request(session):
    handler = LokiQueueHandler(Queue(-1), batch_interval=60, url=emitter_url)
    logger = logging.Logger("batched")
    logger.addHandler(handler)

    for index in range(5):
        logger.info("Test %s", index)
    assert session.posts == [], "records must be buffered until the interval elapses"

    handler.close()

    assert len(session.posts) == 1
    assert len(session.posts[0]["streams"]) == 5


@pytest.mark.parametrize("batch_interval", [None, 60])
def test_queue_preserves_otel_and_explicit_metadata(session, batch_interval):
    handler = LokiQueueHandler(
        Queue(-1), batch_interval=batch_interval, url=emitter_url,
        structured_metadata={"source": "test"},
        props_to_structured_metadata={"otelTraceID": "trace_id"},
    )
    logger = logging.Logger("metadata")
    logger.addHandler(handler)
    try:
        logger.info("Test", extra={
            "otelTraceID": "abc123", "structured_metadata": {"user_id": "user123"},
        })
    finally:
        handler.close()

    assert session.posts[0]["streams"][0]["values"][0][1:] == [
        "Test", {"source": "test", "trace_id": "abc123", "user_id": "user123"},
    ]


def test_error_burst_does_not_push_per_record(session):
    """MemoryHandler flushes on ERROR by default; errors are what arrive in bursts."""
    handler = LokiQueueHandler(Queue(-1), batch_interval=60, url=emitter_url)
    logger = logging.Logger("errors")
    logger.addHandler(handler)

    for index in range(5):
        logger.error("Test %s", index)
    handler.close()

    assert len(session.posts) == 1


def test_interval_flush_happens_without_further_records(session):
    """shouldFlush is only consulted on emit, so the interval needs its own timer."""
    handler = LokiQueueHandler(Queue(-1), batch_interval=0.1, url=emitter_url)
    logger = logging.Logger("timed")
    logger.addHandler(handler)

    logger.info("Test")
    flushed = wait_for(lambda: bool(session.posts))
    handler.close()

    assert flushed, "buffered record was never flushed on the interval"


def test_loki_logger_does_not_log_synchronously(session):
    loki_logger = LokiLogger(loki_url=emitter_url, batch_interval=60)
    try:
        assert isinstance(loki_logger.handler, LokiQueueHandler)
        assert loki_logger.handler in loki_logger.logger.handlers
        assert not any(
            isinstance(handler, LokiHandler)
            for handler in loki_logger.logger.handlers
        )
    finally:
        loki_logger.logger.removeHandler(loki_logger.handler)
        loki_logger.handler.close()


def test_loki_logger_without_url_adds_no_handler():
    loki_logger = LokiLogger()

    assert loki_logger.handler is None


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded")
@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")
def test_records_are_still_delivered_after_a_fork(monkeypatch, tmp_path):
    """
    A handler built before the fork must keep working in the child.

    This is the `gunicorn --preload` case: the logger is created at import time,
    so every worker inherits a handler whose worker threads did not survive.
    """
    pushed = tmp_path / "pushed.log"

    class FileSession(FakeSession):
        def post(self, url, json=None, headers=None, timeout=None):
            with pushed.open("a") as handle:
                for stream in json["streams"]:
                    handle.write("{0} {1}\n".format(os.getpid(), stream["values"][0][1]))
            return super().post(url, json=json, headers=headers, timeout=timeout)

    monkeypatch.setattr(
        LokiEmitter, "session_class", staticmethod(lambda: FileSession()),
    )

    handler = LokiQueueHandler(Queue(-1), batch_interval=0.1, url=emitter_url)
    logger = logging.Logger("forked")
    logger.addHandler(handler)
    logger.info("from the parent")
    assert wait_for(lambda: pushed.exists())

    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the forked child
        try:
            logger.info("from the child")
            wait_for(lambda: "from the child" in pushed.read_text())
        finally:
            os._exit(0)

    _, status = os.waitpid(pid, 0)
    handler.close()

    assert os.waitstatus_to_exitcode(status) == 0
    lines = pushed.read_text().splitlines()
    assert ["from the child" in line for line in lines].count(True) == 1, (
        "child record was not delivered exactly once: {0}".format(lines)
    )
    child_lines = [line for line in lines if line.startswith("{0} ".format(pid))]
    assert len(child_lines) == 1, "child pushed the parent's records too: {0}".format(lines)


class SequenceSession(FakeSession):
    """Answers each push with the next status code (or raises the next exception)."""

    def __init__(self, outcomes, retry_after=None):
        super().__init__()
        self.outcomes = list(outcomes)
        self.retry_after = retry_after

    def post(self, url, json=None, headers=None, timeout=None):
        outcome = self.outcomes.pop(0) if self.outcomes else 204
        self.posts.append({"streams": json["streams"]})
        if isinstance(outcome, Exception):
            raise outcome
        response = requests.Response()
        response.status_code = outcome
        if self.retry_after is not None:
            response.headers["Retry-After"] = self.retry_after
        return response


def use_sequence(monkeypatch, outcomes, retry_after=None) -> SequenceSession:
    session = SequenceSession(outcomes, retry_after)
    monkeypatch.setattr(LokiEmitter, "session_class", staticmethod(lambda: session))
    return session


def fast_emitter(**kwargs) -> LokiEmitter:
    return LokiEmitter(url=emitter_url, min_backoff=0.001, max_backoff=0.01, **kwargs)


@pytest.mark.parametrize("failure", [429, 500, 503, requests.ConnectionError("reset"), requests.Timeout("slow")])
def test_retryable_failure_is_retried_until_it_succeeds(monkeypatch, failure):
    session = use_sequence(monkeypatch, [failure, failure, 204])

    fast_emitter(max_retries=5)(create_record(), "")

    assert len(session.posts) == 3


def test_retries_run_out_and_the_last_error_is_raised(monkeypatch):
    session = use_sequence(monkeypatch, [429] * 10)

    with pytest.raises(LokiPushError) as excinfo:
        fast_emitter(max_retries=3)(create_record(), "")

    assert excinfo.value.status_code == 429
    assert len(session.posts) == 4  # first attempt + 3 retries


@pytest.mark.parametrize("status_code", [400, 401, 404])
def test_client_errors_are_not_retried(monkeypatch, status_code):
    session = use_sequence(monkeypatch, [status_code, 204])

    with pytest.raises(LokiPushError):
        fast_emitter(max_retries=5)(create_record(), "")

    assert len(session.posts) == 1


def test_bare_handler_does_not_retry_by_default(monkeypatch):
    """A bare LokiHandler pushes on the logging thread: backoff would block it."""
    session = use_sequence(monkeypatch, [429, 204])

    LokiHandler(url=emitter_url).emit(create_record())

    assert len(session.posts) == 1


def test_queue_handler_retries_by_default(monkeypatch):
    session = use_sequence(monkeypatch, [429, 204])
    handler = LokiQueueHandler(Queue(-1), url=emitter_url, min_backoff=0.001, max_backoff=0.01)
    logger = logging.Logger("retried")
    logger.addHandler(handler)

    logger.info("Test")
    delivered = wait_for(lambda: len(session.posts) == 2)
    handler.close()

    assert delivered, "rate limited push was not retried"
    assert session.posts[0]["streams"] == session.posts[1]["streams"]


def test_backoff_doubles_and_is_capped():
    emitter = LokiEmitter(url=emitter_url, min_backoff=1, max_backoff=8)

    for attempt, ceiling in enumerate([1, 2, 4, 8, 8, 8]):
        delay = emitter.backoff_delay(attempt)
        assert ceiling / 2 <= delay <= ceiling


def test_retry_after_is_honoured_within_the_cap():
    emitter = LokiEmitter(url=emitter_url, min_backoff=0.5, max_backoff=30)

    assert emitter.backoff_delay(0, retry_after=10) == 10
    assert emitter.backoff_delay(0, retry_after=3600) == 30


def test_retry_after_header_reaches_the_error(monkeypatch):
    use_sequence(monkeypatch, [429], retry_after="7")

    with pytest.raises(LokiPushError) as excinfo:
        LokiEmitter(url=emitter_url)(create_record(), "")

    assert excinfo.value.retry_after == 7


def test_close_cuts_a_pending_backoff_short(monkeypatch):
    """Shutdown must not sit out minutes of backoff against a rate limiting Loki."""
    session = use_sequence(monkeypatch, [429] * 100)
    handler = LokiQueueHandler(
        Queue(-1), batch_interval=0.05, url=emitter_url, min_backoff=60, max_backoff=60,
    )
    logger = logging.Logger("shutdown")
    logger.addHandler(handler)
    logger.info("Test")
    assert wait_for(lambda: len(session.posts) >= 1)

    started = time.monotonic()
    handler.close()

    assert time.monotonic() - started < 5
