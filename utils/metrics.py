"""CloudWatch custom metrics client with local no-op fallback for unit tests."""
from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Generator

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from config.settings import get_settings
from utils.logger import get_logger

log = get_logger(__name__)


@dataclass
class MetricDimension:
    name: str
    value: str


@dataclass
class MetricsClient:
    namespace: str = field(default_factory=lambda: get_settings().metrics_namespace)
    _cw: object = field(init=False, default=None)

    def __post_init__(self) -> None:
        cfg = get_settings()
        if cfg.enable_cloudwatch and cfg.environment != "dev":
            try:
                self._cw = boto3.client("cloudwatch", region_name=cfg.aws_region)
            except Exception:
                log.warning("cloudwatch_init_failed", fallback="no-op")

    def put_metric(
        self,
        metric_name: str,
        value: float,
        unit: str = "Count",
        dimensions: list[MetricDimension] | None = None,
    ) -> None:
        if self._cw is None:
            log.debug("metric_noop", metric=metric_name, value=value)
            return

        dims = [{"Name": d.name, "Value": d.value} for d in (dimensions or [])]
        try:
            self._cw.put_metric_data(  # type: ignore[attr-defined]
                Namespace=self.namespace,
                MetricData=[
                    {
                        "MetricName": metric_name,
                        "Value": value,
                        "Unit": unit,
                        "Dimensions": dims,
                    }
                ],
            )
        except (BotoCoreError, ClientError) as exc:
            log.error("cloudwatch_put_failed", error=str(exc), metric=metric_name)

    @contextmanager
    def timer(self, metric_name: str) -> Generator[None, None, None]:
        """Context manager that records wall-clock duration as a Milliseconds metric."""
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed_ms = (time.perf_counter() - start) * 1000
            self.put_metric(metric_name, elapsed_ms, unit="Milliseconds")
