import logging
import logging.handlers
from os import getenv
from queue import Queue

from .handlers import LokiQueueHandler

#: Seconds between batched pushes to Loki. Set to 0 to push every record
#: separately (still off the calling thread).
LOKI_BATCH_INTERVAL = float(getenv("LOKI_BATCH_INTERVAL", 2))


class LokiLogger:
    def __init__(
        self,
        loki_url: str | None = None,
        default_loki_labels: dict | None = None,
        headers: dict | None = None,
        log_format: str | None = None,
        log_dateformat: str | None = None,
        log_level: str | int = logging.INFO,
        batch_interval: float | None = None,
        structured_metadata: dict | None = None,
        props_to_structured_metadata: list[str] | dict | None = None,
    ):
        logging.basicConfig(
            format="%(asctime)s %(process)d,%(threadName)s %(filename)s:%(lineno)d [%(levelname)s] %(message)s" if
            log_format is None else log_format,
            datefmt="%Y-%m-%d %H:%M:%S" if log_dateformat is None else log_dateformat,
            level=log_level
        )
        self.logger = logging.getLogger(__name__)
        self.handler: LokiQueueHandler | None = None
        # only log to loki if loki_url is configured
        if loki_url:
            # LokiQueueHandler owns the queue plumbing: the calling thread only
            # puts the record on the queue, and a listener thread does the HTTP
            # push. Attaching a bare LokiHandler here instead would make every
            # log call a blocking POST to Loki on the caller's thread.
            self.handler = LokiQueueHandler(
                Queue(-1),
                batch_interval=LOKI_BATCH_INTERVAL if batch_interval is None else batch_interval,
                url=loki_url,
                tags=default_loki_labels,
                headers=headers,
                structured_metadata=structured_metadata,
                props_to_structured_metadata=props_to_structured_metadata,
            )
            self.logger.addHandler(self.handler)
            self.info(
                "Loki url is configured, logs will be exported to Loki"
            )
        else:
            self.info(
                "Loki url is not configured, logs will not be exported to Loki"
            )

    def flush(self):
        """Push everything currently buffered to Loki."""
        if self.handler is not None:
            self.handler.flush()

    def debug(self, msg: str, tags=None):
        self.logger.debug(msg, extra={
            "tags": tags if tags else {}})

    def info(self, msg: str, tags=None):
        self.logger.info(msg, extra={
            "tags": tags if tags else {}})

    def warning(self, msg: str, tags=None):
        self.logger.warning(msg, extra={
            "tags": tags if tags else {}})

    def error(self, msg: str, tags=None):
        self.logger.error(msg, extra={
            "tags": tags if tags else {}})

    def critical(self, msg: str, tags=None):
        self.logger.critical(msg, extra={
            "tags": tags if tags else {}})

    def exception(self, msg: str, tags=None, exc_info=None):
        self.logger.exception(
            msg, exc_info=exc_info, extra={
                "tags": tags if tags else {}
            }
        )
