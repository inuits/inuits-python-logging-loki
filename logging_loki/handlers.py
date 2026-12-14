# -*- coding: utf-8 -*-

from contextlib import redirect_stderr, redirect_stdout
import functools
import logging
from logging.handlers import MemoryHandler, QueueHandler
from logging.handlers import QueueListener
import os
from queue import Queue
import sys
import threading
import time
from typing import Callable, Optional, Tuple, Union
import weakref

import requests

from logging_loki import const

from logging_loki.emitter import LOKI_MAX_BACKOFF, LOKI_MAX_RETRIES, LOKI_MIN_BACKOFF, BasicAuth, LokiEmitter

#: Number of records buffered before a batch is pushed regardless of the
#: interval. Kept high on purpose: a small capacity defeats batching and is what
#: earns rate limit (429) responses from Loki.
LOKI_MAX_BATCH_BUFFER_SIZE = int(os.environ.get('LOKI_MAX_BATCH_BUFFER_SIZE', 1000))

# capture original stdout and stderr
_sys_out = sys.stdout
_sys_err = sys.stderr

_error_logger = logging.getLogger(const.LOGLOG_LOGGER_NAME)

#: Handlers whose worker threads have to be recreated in a forked child.
#: Threads do not survive a fork, so a handler built before the fork (a logger
#: created at import time under `gunicorn --preload`, for instance) would sit in
#: every worker with nothing left to drain its queue and silently stop
#: delivering logs.
_handlers_to_restart_after_fork: weakref.WeakSet = weakref.WeakSet()


def _replacement_queue(queue: Queue) -> Queue:
    """
    Build a fresh queue to stand in for one that did not survive a fork.

    The inherited queue cannot be reused: its condition variable still holds the
    waiter of the parent's listener thread, so the first `notify()` would wake
    that dead waiter instead of the child's own listener and no record would
    ever be dequeued. Its contents are the parent's records anyway, and the
    parent still has its own listener to push them.
    """
    try:
        return type(queue)(-1)
    except Exception:
        return Queue(-1)


def _restart_workers_after_fork() -> None:
    for handler in list(_handlers_to_restart_after_fork):
        # noinspection PyBroadException
        try:
            handler.restart_worker()
        except Exception as exc:
            _error_logger.error(exc, exc_info=True)


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_restart_workers_after_fork)

def with_original_stdout(method: Callable):
    @functools.wraps(method)
    def _impl(self, *method_args, **method_kwargs):
        with redirect_stdout(_sys_out):
            with redirect_stderr(_sys_err):
                return method(self, *method_args, **method_kwargs)
    return _impl

class LokiQueueHandler(QueueHandler):
    """This handler automatically creates listener and `LokiHandler` to handle logs queue."""

    handler: Union['LokiBatchHandler', 'LokiHandler']

    def __init__(self, queue: Queue, batch_interval: Optional[float] = None, **kwargs):
        """
        Create new logger handler with the specified queue and kwargs for the `LokiHandler`.

        Unlike a bare `LokiHandler`, failed pushes are retried with backoff by
        default (`LOKI_MAX_RETRIES`): the wait happens on the listener thread,
        while new records keep queueing up behind it.
        """
        super().__init__(queue)

        kwargs.setdefault("max_retries", LOKI_MAX_RETRIES)
        loki_handler = LokiHandler(**kwargs)  # noqa: WPS110
        self.loki_handler = loki_handler
        self.handler = LokiBatchHandler(batch_interval, target=loki_handler) if batch_interval else loki_handler

        self.listener = QueueListener(self.queue, self.handler)
        self.listener.start()
        self._listener_running = True
        _handlers_to_restart_after_fork.add(self)

    def restart_worker(self) -> None:
        """Recreate the queue and listener thread, and reset the chain below."""
        self.queue = _replacement_queue(self.queue)
        self.handler.restart_worker()
        self.listener = QueueListener(self.queue, self.handler)
        self.listener.start()
        self._listener_running = True

    def _stop_listener(self) -> None:
        """Stop the listener once, draining the queue into the target handler."""
        if getattr(self, '_listener_running', False):
            self._listener_running = False
            self.listener.stop()

    def flush(self) -> None:
        super().flush()
        self.handler.flush()

    def close(self) -> None:
        """
        Drain and push everything still in flight before shutting down.

        `logging.shutdown()` calls this at interpreter exit. Stopping the
        listener first drains the queue into the batch handler; flushing it
        afterwards pushes the records still sitting in the batch buffer.
        """
        try:
            # A push stuck in backoff would keep the listener from stopping:
            # give up retrying, so shutdown makes one last attempt per batch.
            self.loki_handler.emitter.stop_retrying()
            self._stop_listener()  # drains the queue into the target handler
            self.handler.close()   # flushes what is buffered, then releases it
        finally:
            super().close()

    def __del__(self):
        self._stop_listener()

class LokiHandler(logging.Handler):
    """
    Log handler that sends log records to Loki.

    `Loki API <https://github.com/grafana/loki/blob/master/docs/api.md>`_
    """

    emitter: LokiEmitter

    def __init__(
        self,
        url: str,
        tags: Optional[dict] = None,
        headers: Optional[dict] = None,
        auth: Optional[BasicAuth] = None,
        as_json: Optional[bool] = False,
        props_to_labels: Optional[list[str]] = None,
        level_tag: Optional[str] = const.level_tag,
        logger_tag: Optional[str] = const.logger_tag,
        verify: Union[bool, str] = True,
        timeout: Optional[Union[float, Tuple[float, float]]] = None,
        structured_metadata: Optional[dict] = None,
        props_to_structured_metadata: Optional[list[str] | dict] = None,
        max_retries: int = 0,
        min_backoff: float = LOKI_MIN_BACKOFF,
        max_backoff: float = LOKI_MAX_BACKOFF,
    ):
        """
        Create new Loki logging handler.

        Arguments:
            url: Endpoint used to send log entries to Loki (e.g. `https://my-loki-instance/loki/api/v1/push`).
            tags: Default tags added to every log record.
            auth: Optional tuple with username and password for basic HTTP authentication.
            headers: Optional record with headers that are send with each POST to loki.
            as_json: Flag to support sending entire JSON record instead of only the message.
            props_to_labels: List of properties that should be converted to loki labels.
            level_tag: Label name indicating logging level.
            logger_tag: Label name indicating logger name.
            verify: Either a boolean, in which case it controls whether we verify the server's TLS certificate, or a string, in which case it must be a path to a CA bundle to use.
            timeout: Optional timeout passed to `requests`, either a single value or a `(connect, read)` tuple. Defaults to the emitter's own timeout.
            structured_metadata: Default metadata attached to each log entry.
            props_to_structured_metadata: List of record properties to send as metadata, or a dict to rename them.
            max_retries: Retries of a push that failed with a 429, a 5xx or a network error. Defaults to `0` here, because
                this handler pushes on the thread that logs; `LokiQueueHandler` enables retries by default.
            min_backoff: Seconds before the first retry; doubles on every following one.
            max_backoff: Upper bound, in seconds, of a single wait between retries.

        """
        super().__init__()
        emitter_kwargs = {} if timeout is None else {"timeout": timeout}
        self.emitter = LokiEmitter(
            url, tags, headers, auth, as_json, props_to_labels, level_tag, logger_tag, verify,
            structured_metadata=structured_metadata,
            props_to_structured_metadata=props_to_structured_metadata,
            max_retries=max_retries, min_backoff=min_backoff, max_backoff=max_backoff,
            **emitter_kwargs,
        )

    def handleError(self, exc: Exception):  # noqa: N802
        """
        Report the error, closing the emitter only if the transport is suspect.

        A push Loki answered and rejected (429, 4xx, 5xx) says nothing about the
        connection. Closing the session on those would force a fresh TCP + TLS
        handshake for every following log record, which is far more expensive
        than the failed push itself.
        """
        _error_logger.error(exc, exc_info=True)
        if isinstance(exc, requests.RequestException):
            self.emitter.close()

    def restart_worker(self) -> None:
        """Give up the session inherited from the parent process."""
        self.emitter.reset_session()

    def close(self) -> None:
        """Stop retrying and release the HTTP session before shutting down."""
        try:
            self.emitter.stop_retrying()
            self.emitter.close()
        finally:
            super().close()

    @with_original_stdout
    def emit(self, record: logging.LogRecord):
        """Send log record to Loki."""
        # noinspection PyBroadException
        try:
            self.emitter(record, self.format(record))
        except Exception as exc:
            self.handleError(exc)

    @with_original_stdout
    def emit_batch(self, records: list[logging.LogRecord]):
        """Send a batch of log records to Loki."""
        # noinspection PyBroadException
        try:
            self.emitter.emit_batch([(record, self.format(record)) for record in records])
        except Exception as exc:
            self.handleError(exc)

class LokiBatchHandler(MemoryHandler):
    interval: float # The interval at which batched logs are sent in seconds
    _last_flush_time: float
    target: LokiHandler

    def __init__(self, interval: float, capacity: int = LOKI_MAX_BATCH_BUFFER_SIZE, **kwargs):
        # MemoryHandler flushes on every record at or above flushLevel (ERROR by
        # default), so an error burst would push once per record. Errors are
        # exactly what arrives in bursts, so let the interval govern them too.
        kwargs.setdefault("flushLevel", logging.CRITICAL)
        super().__init__(capacity, **kwargs)
        self.interval = interval
        self._last_flush_time = time.time()
        self._stopped = threading.Event()
        self._start_flush_thread()

    def _start_flush_thread(self) -> None:
        self._flush_thread = threading.Thread(
            target=self._flush_periodically,
            name="LokiBatchFlush",
            daemon=True,
        )
        self._flush_thread.start()

    def _flush_periodically(self) -> None:
        """
        Flush on the interval even while no records arrive.

        `shouldFlush` is only consulted when a record is emitted, so without
        this the last records before a quiet period would sit in the buffer
        until the next log call.
        """
        while not self._stopped.wait(self.interval):
            if time.time() - self._last_flush_time >= self.interval:
                self.flush()

    def restart_worker(self) -> None:
        """Recreate the flush timer thread and reset the target handler."""
        self.buffer.clear()  # these records belong to the parent process
        self._stopped = threading.Event()
        self._start_flush_thread()
        self.target.restart_worker()

    def close(self) -> None:
        """Stop the timer, flush what is left, and close the target handler."""
        self._stopped.set()
        target = self.target
        if target is not None:
            target.emitter.stop_retrying()  # the final flush gets one attempt
        try:
            super().close()  # flushes the buffer, then drops the target
        finally:
            if target is not None:
                target.close()

    def flush(self) -> None:
        self.acquire()
        try:
            if self.target and self.buffer:
                self.target.emit_batch(self.buffer)
                self.buffer.clear()
        finally:
            self._last_flush_time = time.time()
            self.release()

    def shouldFlush(self, record: logging.LogRecord) -> bool:
        return (
            super().shouldFlush(record) or 
            (time.time() - self._last_flush_time >= self.interval)
        )
