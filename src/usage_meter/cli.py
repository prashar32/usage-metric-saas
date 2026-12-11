"""Command line entry point: ``usage-meter <command>``."""

import argparse
import logging
from collections.abc import Sequence

import uvicorn

from usage_meter.config import get_settings
from usage_meter.log import configure_logging

log = logging.getLogger("usage_meter.cli")


def serve() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    log.info(
        "starting api on %s:%d: %d workers x pool max %d = up to %d database connections",
        settings.api_host,
        settings.api_port,
        settings.api_workers,
        settings.db_pool_max,
        settings.max_api_connections,
    )
    uvicorn.run(
        "usage_meter.api.app:app",
        host=settings.api_host,
        port=settings.api_port,
        workers=settings.api_workers,
        log_level=settings.log_level,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="usage-meter", description="Usage metering service")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    commands.add_parser("serve", help="run the HTTP API under uvicorn")

    args = parser.parse_args(argv)
    if args.command == "serve":
        serve()
