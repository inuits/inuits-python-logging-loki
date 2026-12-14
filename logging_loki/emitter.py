# -*- coding: utf-8 -*-

import atexit
import copy
import functools
import json
import logging
import os
import random
import threading
import time
import weakref
from email.utils import parsedate_to_datetime
from logging.config import ConvertingDict
from typing import Any, Callable, Dict, Optional, Tuple, Union

import requests

from logging_loki import const

BasicAuth = Optional[Tuple[str, str]]

#: Connect/read timeout for a push to Loki. Never post without one: an
#: unresponsive Loki would otherwise block the emitting thread indefinitely.
LOKI_CONNECT_TIMEOUT = float(os.environ.get('LOKI_CONNECT_TIMEOUT', 2))
LOKI_READ_TIMEOUT = float(os.environ.get('LOKI_READ_TIMEOUT', 5))

#: Retry settings for a failed push, modelled on Grafana Alloy's `loki.write`
#: (`min_backoff_period`, `max_backoff_period`, `max_backoff_retries`). They
#: only apply where the push happens off the calling thread
#: (`LokiQueueHandler`); a bare `LokiHandler` or `LokiEmitter` does not retry
#: unless asked to, since it would block the thread that logged.
LOKI_MAX_RETRIES = int(os.environ.get('LOKI_MAX_RETRIES', 10))
LOKI_MIN_BACKOFF = float(os.environ.get('LOKI_MIN_BACKOFF', 0.5))
LOKI_MAX_BACKOFF = float(os.environ.get('LOKI_MAX_BACKOFF', 300))

#: Status codes worth retrying: rate limiting and server-side failures. Any
#: other rejection (400 for a malformed or too old entry, 401, ...) fails the
#: same way on every attempt.
RETRYABLE_STATUS_CODES = frozenset({429}) | frozenset(range(500, 600))

_error_logger = logging.getLogger(const.LOGLOG_LOGGER_NAME)

#: Every emitter, so retries can be called off at interpreter exit.
_emitters: weakref.WeakSet = weakref.WeakSet()


@atexit.register
def _stop_all_retries() -> None:
    """
    Call off backoff everywhere before `logging.shutdown()` flushes.

    atexit runs handlers last-registered-first, and `logging` registered its
    shutdown when it was imported, before this module: this runs first. Without
    it the final flush could sit out minutes of backoff against a Loki that
    keeps answering 429.
    """
    for emitter in list(_emitters):
        emitter.stop_retrying()


class LokiPushError(ValueError):
    """
    Loki answered a push with an unexpected status code.

    The request completed, so the connection itself is still healthy: a 429 is
    backpressure, not a broken socket. Subclasses `ValueError` to stay
    compatible with callers that caught the previously raised error.
    """

    def __init__(self, status_code: int, retry_after: Optional[float] = None):
        self.status_code = status_code
        #: Seconds the server asked us to wait (`Retry-After`), if it said so.
        self.retry_after = retry_after
        super().__init__(
            "Unexpected Loki API response status code: {0}".format(status_code)
        )


def with_lock(method: Callable):
    @functools.wraps(method)
    def _impl(self, *method_args, **method_kwargs):
        # Prevent "recursion" when e.g. urllib3 logs debug messages on POST
        if not self._lock.acquire(blocking=False):
            return
        try:
            return method(self, *method_args, **method_kwargs)
        finally:
            self._lock.release()

    return _impl


def parse_retry_after(value: Any) -> Optional[float]:
    """Read a `Retry-After` header: either delay-seconds or an HTTP date."""
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
    except (TypeError, ValueError, IndexError, OverflowError):
        return None


def is_retryable(exc: Exception) -> bool:
    """Whether a failed push may succeed when sent again unchanged."""
    if isinstance(exc, LokiPushError):
        return exc.status_code in RETRYABLE_STATUS_CODES
    return isinstance(exc, (requests.ConnectionError, requests.Timeout))


class LokiEmitter:
    """Base Loki emitter class."""

    success_response_code = const.success_response_code
    label_allowed_chars = const.label_allowed_chars
    label_replace_with = const.label_replace_with
    session_class = requests.Session

    def __init__(
        self,
        url: str,
        tags: Optional[dict] = None,
        headers: Optional[dict] = None,
        auth: BasicAuth = None,
        as_json: bool = False,
        props_to_labels: Optional[list[str] | dict] = None,
        level_tag: Optional[str] = const.level_tag,
        logger_tag: Optional[str] = const.logger_tag,
        verify: Union[bool, str] = True,
        timeout: Union[float, Tuple[float, float]] = (
            LOKI_CONNECT_TIMEOUT,
            LOKI_READ_TIMEOUT,
        ),
        structured_metadata: Optional[dict] = None,
        props_to_structured_metadata: Optional[list[str] | dict] = None,
        max_retries: int = 0,
        min_backoff: float = LOKI_MIN_BACKOFF,
        max_backoff: float = LOKI_MAX_BACKOFF,
    ):
        """
        Create new Loki emitter.

        Arguments:
            url: Endpoint used to send log entries to Loki (e.g. `https://my-loki-instance/loki/api/v1/push`).
            tags: Default tags added to every log record.
            auth: Optional tuple with username and password for basic HTTP authentication.
            timeout: Timeout passed to `requests`, either a single value or a
                `(connect, read)` tuple.
            structured_metadata: Default metadata attached to each log entry.
            props_to_structured_metadata: Record properties to copy as metadata,
                either a list of names or a dict mapping properties to metadata keys.
            max_retries: How often a push that failed with a 429, a 5xx or a
                network error is sent again before its records are dropped.
                `0` (the default) never retries.
            min_backoff: Seconds to wait before the first retry. The wait
                doubles on every following retry.
            max_backoff: Upper bound, in seconds, of a single wait, also when
                Loki asks for a longer one with `Retry-After`.
        """
        #: Tags that will be added to all records handled by this handler.
        self.tags = tags or {}
        #: Headers that will be added to all requests handled by this emitter.
        self.headers = headers or {}
        #: Loki JSON push endpoint (e.g `http://127.0.0.1/loki/api/v1/push`)
        self.url = url
        #: Optional tuple with username and password for basic authentication.
        self.auth = auth
        #: Optional bool, send record as json?
        self.as_json = as_json
        #: Optional list, convert properties to loki labels or dict to remap original properties to loki labels
        self.props_to_labels = props_to_labels or []
        #: Label name indicating logging level.
        self.level_tag: str = level_tag
        #: Label name indicating logger name.
        self.logger_tag: str = logger_tag
        # verify param to be past to requests, can be a bool (to enable/disable SSL verification) or a path to a CA bundle
        self.verify = verify
        #: Timeout passed to requests, a single value or a (connect, read) tuple
        self.timeout = timeout
        self.structured_metadata = structured_metadata or {}
        self.props_to_structured_metadata = props_to_structured_metadata or []
        #: Retries of a failed push, and the backoff between them.
        self.max_retries = max_retries
        self.min_backoff = min_backoff
        self.max_backoff = max_backoff

        self._session: Optional[requests.Session] = None
        self._lock = threading.Lock()
        #: Set on shutdown: a pending backoff ends at once and is not retried,
        #: so a Loki that keeps answering 429 cannot hang interpreter exit.
        self._stop_retrying = threading.Event()
        _emitters.add(self)

    @with_lock
    def __call__(self, record: logging.LogRecord, line: str):
        """Send log record to Loki."""
        payload = self.build_payload(record, line)
        self._post_to_loki(payload)

    @staticmethod
    def convert_stream_key_values_to_string(payload):
        """To prevent error 400 when a label isn't a string for Loki 2.9.4"""
        if "streams" in payload:
            for stream_data in payload["streams"]:
                if "stream" in stream_data:
                    stream = stream_data["stream"]
                    for key, value in stream.items():
                        if value is None:
                            stream[key] = "null"
                        elif not isinstance(value, str):
                            stream[key] = str(stream[key])
        return payload

    def _post_to_loki(self, payload: dict):
        """
        Push the payload, retrying with exponential backoff like Alloy does.

        Rate limiting (429), server errors (5xx) and network errors are retried
        up to `max_retries` times; the last error is raised once they run out,
        and the records in this payload are dropped.
        """
        payload = self.convert_stream_key_values_to_string(payload)
        attempt = 0
        while True:
            try:
                self._post_once(payload)
                return
            except Exception as exc:
                if (
                    attempt >= self.max_retries
                    or self._stop_retrying.is_set()
                    or not is_retryable(exc)
                ):
                    raise
                if isinstance(exc, requests.RequestException):
                    self.close()  # the connection is suspect: reconnect
                delay = self.backoff_delay(attempt, getattr(exc, "retry_after", None))
                attempt += 1
                _error_logger.warning(
                    "Push to Loki failed (%s), retry %d/%d in %.1fs",
                    exc, attempt, self.max_retries, delay,
                )
                if self._stop_retrying.wait(delay):
                    raise

    def _post_once(self, payload: dict):
        resp = self.session.post(
            self.url, json=payload, headers=self.headers, timeout=self.timeout
        )
        if resp.status_code != self.success_response_code:
            raise LokiPushError(
                resp.status_code,
                retry_after=parse_retry_after(resp.headers.get("Retry-After")),
            )

    def backoff_delay(self, attempt: int, retry_after: Optional[float] = None) -> float:
        """
        Seconds to wait before retry number `attempt + 1`.

        Doubles from `min_backoff` up to `max_backoff`, with jitter so that
        workers rate limited at the same moment do not retry in lockstep. A
        `Retry-After` from the server is honoured, still capped at `max_backoff`.
        """
        delay = min(self.max_backoff, self.min_backoff * (2 ** attempt))
        delay = random.uniform(delay / 2, delay)
        if retry_after is not None:
            delay = max(delay, retry_after)
        return min(delay, self.max_backoff)

    def stop_retrying(self):
        """Give up pending and future retries: used when shutting down."""
        self._stop_retrying.set()

    @property
    def session(self) -> requests.Session:
        """Create HTTP session."""
        if self._session is None:
            self._session = self.session_class()
            self._session.auth = self.auth or None
            self._session.verify = self.verify
        return self._session

    def reset_session(self):
        """
        Drop the session without closing it, for use in a forked child.

        The parent process still owns the underlying socket, so closing it here
        would break the parent's connection. The next push builds a new session.

        The lock is recreated too: a parent thread that was pushing (or waiting
        out a backoff) at fork time leaves it held in the child forever, and
        every record of the child would be dropped.
        """
        self._session = None
        self._lock = threading.Lock()
        self._stop_retrying = threading.Event()

    def close(self):
        """Close HTTP session."""
        if self._session is not None:
            self._session.close()
            self._session = None

    @functools.lru_cache(const.format_label_lru_size)
    def format_label(self, label: str) -> str:
        """
        Build label to match prometheus format.

        `Label format <https://prometheus.io/docs/concepts/data_model/#metric-names-and-labels>`_
        """
        for char_from, char_to in self.label_replace_with:
            label = label.replace(char_from, char_to)
        return "".join(char for char in label if char in self.label_allowed_chars)

    def build_tags(self, record: logging.LogRecord, line: str) -> Dict[str, Any]:
        """Return tags that must be send to Loki with a log record."""
        tags = dict(self.tags) if isinstance(self.tags, ConvertingDict) else self.tags
        tags = copy.deepcopy(tags)
        if self.level_tag:
            tags[self.level_tag] = record.levelname.lower()
        if self.logger_tag:
            tags[self.logger_tag] = record.name

        extra_tags = {}
        if self.props_to_labels:
            jsonline = json.loads(line) if self.as_json else {}
            for k in self.props_to_labels:
                if prop_value := getattr(record, k, None) or jsonline.get(k, None):
                    if isinstance(self.props_to_labels, list):
                        extra_tags.update({k: str(prop_value)})
                    else:
                        extra_tags.update({self.props_to_labels[k]: str(prop_value)})
        if isinstance(passed_tags := getattr(record, "tags", {}), dict):
            extra_tags = extra_tags | passed_tags

        for tag_name, tag_value in extra_tags.items():
            cleared_name = self.format_label(tag_name)
            if cleared_name:
                tags[cleared_name] = tag_value

        return tags

    def build_structured_metadata(self, record: logging.LogRecord) -> dict:
        """Build flat, string-valued metadata without modifying the record."""
        metadata = dict(self.structured_metadata)
        for prop in self.props_to_structured_metadata:
            if hasattr(record, prop):
                key = (
                    prop if isinstance(self.props_to_structured_metadata, list)
                    else self.props_to_structured_metadata[prop]
                )
                metadata[key] = getattr(record, prop)

        passed_metadata = getattr(record, "structured_metadata", None)
        if passed_metadata is not None:
            if not isinstance(passed_metadata, dict):
                raise TypeError("structured_metadata must be a dict")
            metadata.update(passed_metadata)

        result = {}
        for key, value in metadata.items():
            if not isinstance(key, str):
                raise TypeError("structured metadata keys must be strings")
            if value is not None and not isinstance(value, (str, int, float, bool)):
                raise TypeError("structured metadata values must be scalars")
            result[key] = "null" if value is None else str(value)
        return result

    def build_payload(self, record: logging.LogRecord, line: str) -> dict:
        """Build JSON payload with a log entry."""
        labels = self.build_tags(record, line)
        ns = 1e9
        ts = str(int(time.time() * ns))

        line = (
            json.dumps(record, default=lambda obj: obj.__dict__)
            if self.as_json
            else line
        )

        values = [ts, line]
        metadata = self.build_structured_metadata(record)
        if metadata:
            values.append(metadata)

        stream = {
            "stream": labels,
            "values": [values],
        }
        return {"streams": [stream]}

    @with_lock
    def emit_batch(self, records: list[Tuple[logging.LogRecord, str]]):
        """Send log records to Loki."""
        streams = [
            self.build_payload(record[0], record[1])["streams"][0] for record in records
        ]
        self._post_to_loki({"streams": streams})
