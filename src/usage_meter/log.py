"""Logging setup shared by the CLI and every uvicorn worker process."""

import logging

from usage_meter.config import LogLevel

_FORMAT = "%(asctime)s %(levelname)s %(process)d %(name)s: %(message)s"


def configure_logging(level: LogLevel) -> None:
    """Configure the root logger once per process. Later calls are no-ops."""
    logging.basicConfig(level=level.upper(), format=_FORMAT)
