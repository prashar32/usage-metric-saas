"""Command line entry point: ``usage-meter <command>``."""

import argparse
import asyncio
import logging
from collections.abc import Sequence

import uvicorn

from usage_meter.config import get_settings
from usage_meter.log import configure_logging
from usage_meter.migrate import MigrationError, migrate_database

log = logging.getLogger("usage_meter.cli")


def serve() -> int:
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
    return 0


def migrate() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        applied = asyncio.run(migrate_database(settings))
    except MigrationError as exc:
        log.error("migration failed: %s", exc)
        return 1
    log.info("migrate finished: %d migration(s) applied", len(applied))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="usage-meter", description="Usage metering service")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    commands.add_parser("serve", help="run the HTTP API under uvicorn")
    commands.add_parser("migrate", help="apply pending schema migrations as the owner role")

    args = parser.parse_args(argv)
    if args.command == "serve":
        return serve()
    if args.command == "migrate":
        return migrate()
    parser.error(f"unknown command {args.command!r}")  # unreachable: argparse validates choices
