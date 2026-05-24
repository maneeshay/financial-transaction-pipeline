"""Kinesis producer — publishes transaction records to the ingestion stream.

Uses PutRecords (batch) for throughput; falls back to PutRecord on partial
failures rather than re-submitting the entire batch.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterable, Sequence

import boto3
from tenacity import retry, stop_after_attempt, wait_exponential

from config.settings import get_settings
from ingestion.schema import TransactionRecord
from utils.logger import get_logger
from utils.metrics import MetricDimension, MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()

# Kinesis hard limits
_MAX_BATCH_SIZE = 500
_MAX_RECORD_SIZE_BYTES = 1_048_576  # 1 MiB


@dataclass
class ProduceResult:
    succeeded: int = 0
    failed: int = 0
    failed_records: list[dict] = field(default_factory=list)


class KinesisProducer:
    def __init__(self, stream_name: str | None = None) -> None:
        cfg = get_settings()
        self._stream = stream_name or cfg.kinesis_stream_name
        self._client = boto3.client("kinesis", region_name=cfg.aws_region)
        log.info("kinesis_producer_init", stream=self._stream)

    def publish(self, transactions: Iterable[TransactionRecord]) -> ProduceResult:
        """Publish an iterable of transactions; batches automatically."""
        result = ProduceResult()
        batch: list[TransactionRecord] = []

        for txn in transactions:
            batch.append(txn)
            if len(batch) >= _MAX_BATCH_SIZE:
                self._flush(batch, result)
                batch.clear()

        if batch:
            self._flush(batch, result)

        log.info(
            "producer_publish_complete",
            stream=self._stream,
            succeeded=result.succeeded,
            failed=result.failed,
        )
        metrics.put_metric("KinesisRecordsPublished", result.succeeded)
        metrics.put_metric("KinesisRecordsFailed", result.failed)
        return result

    @retry(
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    def _flush(self, batch: list[TransactionRecord], result: ProduceResult) -> None:
        records = self._build_records(batch)
        response = self._client.put_records(StreamName=self._stream, Records=records)
        failed_count: int = response.get("FailedRecordCount", 0)

        if failed_count == 0:
            result.succeeded += len(batch)
            return

        # Retry only the failed subset to avoid re-publishing successes
        retry_batch: list[TransactionRecord] = []
        for i, resp_record in enumerate(response["Records"]):
            if "ErrorCode" in resp_record:
                result.failed_records.append(
                    {"record": batch[i].to_kinesis_dict(), "error": resp_record["ErrorCode"]}
                )
                retry_batch.append(batch[i])
            else:
                result.succeeded += 1

        if retry_batch:
            log.warning(
                "kinesis_partial_failure",
                failed=len(retry_batch),
                retrying=True,
            )
            # Exponential back-off handled by tenacity; we recurse with the failed slice
            self._flush(retry_batch, result)

    def _build_records(self, batch: list[TransactionRecord]) -> list[dict]:
        records = []
        for txn in batch:
            data = json.dumps(txn.to_kinesis_dict()).encode("utf-8")
            if len(data) > _MAX_RECORD_SIZE_BYTES:
                log.error("record_too_large", transaction_id=txn.transaction_id, size=len(data))
                continue
            records.append(
                {
                    "Data": data,
                    # Partition on account_id so all events for one account land on the same shard
                    "PartitionKey": txn.account_id,
                }
            )
        return records
