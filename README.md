# python-logging-loki

[![PyPI version](https://img.shields.io/pypi/v/inuits-python-logging-loki.svg)](https://pypi.org/project/inuits-python-logging-loki/)
[![Python version](https://img.shields.io/badge/python-3.6%20%7C%203.8%20%7C%203.7%20%7C%203.9%20%7C%203.10%20%7C%203.11-blue.svg)](https://www.python.org/)
[![License](https://img.shields.io/pypi/l/python-logging-loki.svg)](https://opensource.org/licenses/MIT)
[![Build Status](https://travis-ci.org/GreyZmeem/python-logging-loki.svg?branch=master)](https://travis-ci.org/GreyZmeem/python-logging-loki)

Python logging handler for Loki.  
https://grafana.com/loki

# Installation

```bash
pip install inuits-python-logging-loki
```

# Usage

```python
import logging
import logging_loki


handler = logging_loki.LokiHandler(
    url="https://my-loki-instance/loki/api/v1/push",
    tags={"application": "my-app"},
    headers={"X-Scope-OrgID": "example-id"},
    auth=("username", "password"),
    props_to_labels = ["foo"]
)

logger = logging.getLogger("my-logger")
logger.addHandler(handler)
logger.error(
    "Something happened",
    extra={"tags": {"service": "my-service"}},
)
```

Example above will send `Something happened` message along with these labels:

- Default labels from handler
- Message level as `serverity`
- Logger's name as `logger`
- Labels from `tags` item of `extra` dict
- Property `foo` from log record will be sent as loki label

## Properties to label

Using a dict instead of a list for `props_to_labels` will enable renaming labels

```python
handler = logging_loki.LokiHandler(
    url="https://my-loki-instance/loki/api/v1/push",
    tags={"application": "my-app"},
    props_to_labels = {
        "otelTraceID": "trace_id",
        "otelSpanID":  "span_id"
    }
)
```

In this case, the properties `otelTraceID` & `otelSpanID` will be renamed to `trace_id` & `span_id` loki labels

## Structured metadata and OpenTelemetry

Use `props_to_structured_metadata` to send properties from a Python `LogRecord`
as per-entry structured metadata. For example, when OpenTelemetry logging
instrumentation injects `otelTraceID` and `otelSpanID`, configure:

```python
handler = logging_loki.LokiHandler(
    url="https://my-loki-instance/loki/api/v1/push",
    tags={"application": "my-app"},
    props_to_structured_metadata={
        "otelTraceID": "trace_id",
        "otelSpanID": "span_id",
    },
    structured_metadata={"deployment": "production"},
)
logger = logging.getLogger("my-logger")
logger.addHandler(handler)
logger.info(
    "Request completed",
    extra={"structured_metadata": {"user_id": "user123"}},
)
```

A list such as `["otelTraceID", "otelSpanID"]` keeps the original property
names; a dict renames them. Missing properties are omitted. These options also
work with `LokiQueueHandler` (including batching) and `LokiLogger`.

Metadata is sent as the third item in `[timestamp, message, metadata]`, following
[Loki's JSON push API](https://grafana.com/docs/loki/latest/reference/loki-http-api/#ingest-logs).
Trace and span IDs configured this way are metadata rather than stream labels.
This uses the existing Loki push endpoint; OpenTelemetry instrumentation must
be configured separately to inject the record properties.

Handler defaults in `structured_metadata` are overridden by mapped record
properties, then by `extra["structured_metadata"]`. Keys must be strings.
Scalar values are converted to strings (`None` becomes `"null"`); nested objects
and arrays are rejected. Empty metadata is omitted, preserving the existing
two-item log entry format. Loki must be configured to accept
[structured metadata](https://grafana.com/docs/loki/latest/get-started/labels/structured-metadata/).

## Non-blocking mode

Adding a `LokiHandler` to a logger directly is **blocking**: every log call does an
HTTP POST to Loki on the calling thread and waits for the response. In a request
handler that puts Loki's latency (and Loki's rate limiting) straight into your own
response time.

Use `LokiQueueHandler` instead. It attaches to the logger, creates the
`LokiHandler` and a `QueueListener`, and starts the listener, so the calling
thread only puts the record on a queue.

```python
import logging_loki
from queue import Queue


handler = logging_loki.LokiQueueHandler(
    Queue(-1),
    batch_interval=2,  # seconds; omit or pass 0 to push every record separately
    url="https://my-loki-instance/loki/api/v1/push",
    tags={"application": "my-app"},
    headers={"X-Scope-OrgID": "example-id"},
    auth=("username", "password"),
    props_to_labels=["foo"],
)

logger = logging.getLogger("my-logger")
logger.addHandler(handler)
logger.error(...)
```

If you wire the queue up by hand, **you must start the listener yourself** —
a `QueueListener` that is never started means nothing ever drains the queue and
no log line reaches Loki:

```python
queue = Queue(-1)
handler = logging.handlers.QueueHandler(queue)
handler_loki = logging_loki.LokiHandler(url=..., tags=...)
listener = logging.handlers.QueueListener(queue, handler_loki)
listener.start()  # <- required
```

## Batching and timeouts

With `batch_interval` set, records are buffered and pushed as one request. This
is what keeps Loki from answering with `429 Too Many Requests`: without it every
log line is its own POST and its own stream.

| Variable | Default | Meaning |
| --- | --- | --- |
| `LOKI_BATCH_INTERVAL` | `2` | Seconds between batched pushes (`LokiLogger` only). `0` disables batching. |
| `LOKI_MAX_BATCH_BUFFER_SIZE` | `1000` | Records buffered before a push happens regardless of the interval. |
| `LOKI_CONNECT_TIMEOUT` | `2` | Connect timeout, in seconds, for a push to Loki. |
| `LOKI_READ_TIMEOUT` | `5` | Read timeout, in seconds, for a push to Loki. |
| `LOKI_MAX_RETRIES` | `10` | Retries of a failed push (`LokiQueueHandler` only). `0` disables retrying. |
| `LOKI_MIN_BACKOFF` | `0.5` | Seconds before the first retry; doubles on every following one. |
| `LOKI_MAX_BACKOFF` | `300` | Upper bound, in seconds, of a single wait between retries. |

## Retries

Like Grafana Alloy's `loki.write`, `LokiQueueHandler` retries a push that failed
with `429 Too Many Requests`, a `5xx` or a network error, using exponential
backoff with jitter (0.5s, 1s, 2s, … capped at 5 minutes, 10 retries by default).
A `Retry-After` header from Loki is honoured, within the same cap. While a push
waits, new records keep queueing up behind it and are sent once it goes through.

Other rejections (`400` for a malformed or too old entry, `401`, …) are not
retried. Once the retries run out, `logging_loki.emitter.LokiPushError` is
reported and the records in that batch are dropped. The HTTP session is kept
open on a rejected push, since the connection is still healthy — only a
transport-level failure closes it and forces a reconnect.

A bare `LokiHandler` does not retry by default, because it pushes on the thread
that logs; pass `max_retries=` to change that. At shutdown, pending backoff is
called off, so the final flush makes one attempt and exit is never held up.

## Forking servers

`LokiQueueHandler` does its work on background threads, and threads do not
survive `fork()`. Handlers built before the fork — a logger created at import
time under `gunicorn --preload`, for example — recreate their queue, listener
and flush threads in the child automatically, so each worker delivers its own
records and does not re-send the parent's.
