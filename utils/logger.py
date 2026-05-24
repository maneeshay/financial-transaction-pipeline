"""Structured JSON logger backed by structlog.

Every log record carries `service`, `env`, and `correlation_id` by default so
CloudWatch Insights queries can filter without string parsing.
"""
from __future__ import annotations

import logging
import sys
from typing import Any

import structlog

from config.settings import get_settings

_configured = False


def _configure_structlog() -> None:
    global _configured
    if _configured:
        return

    cfg = get_settings()
    log_level = getattr(logging, cfg.log_level.upper(), logging.INFO)

    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.stdlib.add_logger_name,
    ]

    if cfg.environment == "dev":
        # Human-readable output in local dev
        renderer: Any = structlog.dev.ConsoleRenderer()
    else:
        # Machine-parseable JSON in staging/prod
        renderer = structlog.processors.JSONRenderer()

    structlog.configure(
        processors=shared_processors + [renderer],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        logger_factory=structlog.PrintLoggerFactory(sys.stdout),
        cache_logger_on_first_use=True,
    )

    # Also configure stdlib so third-party libraries (pyspark, boto3) flow through
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=log_level,
    )
    _configured = True


def get_logger(name: str) -> structlog.BoundLogger:
    _configure_structlog()
    cfg = get_settings()
    return structlog.get_logger(name).bind(
        service=cfg.app_name,
        env=cfg.environment,
    )
