# -*- coding: utf-8 -*-

import copy
import functools
import json
import logging
import os
import threading
import time
from logging.config import ConvertingDict
from typing import Any, Callable, Dict, Optional, Tuple, Union

import requests

from logging_loki import const

BasicAuth = Optional[Tuple[str, str]]

#: Connect/read timeout for a push to Loki. Never post without one: an
#: unresponsive Loki would otherwise block the emitting thread indefinitely.
LOKI_CONNECT_TIMEOUT = float(os.environ.get('LOKI_CONNECT_TIMEOUT', 2))
LOKI_READ_TIMEOUT = float(os.environ.get('LOKI_READ_TIMEOUT', 5))


class LokiPushError(ValueError):
    """
    Loki answered a push with an unexpected status code.

    The request completed, so the connection itself is still healthy: a 429 is
    backpressure, not a broken socket. Subclasses `ValueError` to stay
    compatible with callers that caught the previously raised error.
    """

    def __init__(self, status_code: int):
        self.status_code = status_code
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

        self._session: Optional[requests.Session] = None
        self._lock = threading.Lock()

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
        payload = self.convert_stream_key_values_to_string(payload)
        resp = self.session.post(
            self.url, json=payload, headers=self.headers, timeout=self.timeout
        )
        # TODO: Enqueue logs instead of raising an error and losing the logs
        if resp.status_code != self.success_response_code:
            raise LokiPushError(resp.status_code)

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
        """
        self._session = None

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
