"""Kinesis Enhanced Fan-Out consumer with checkpointing to S3.

Uses the GetRecords polling model for simplicity; switch to
subscribe_to_shard (EFO) for sub-200 ms latency at scale.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Iterator

import boto3
from botocore.exceptions import ClientError
from tenacity import retry, stop_after_attempt, wait_exponential

from config.settings import get_settings
from ingestion.schema import TransactionRecord
from utils.logger import get_logger
from utils.metrics import MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()


@dataclass
class ShardCheckpoint:
    shard_id: str
    sequence_number: str
    last_updated: str


class KinesisConsumer:
    """Poll-based consumer that processes each shard sequentially.

    For multi-shard parallel consumption, run one KinesisConsumer per shard
    (or one per worker in a thread/process pool).
    """

    def __init__(
        self,
        stream_name: str | None = None,
        handler: Callable[[list[TransactionRecord]], None] | None = None,
    ) -> None:
        cfg = get_settings()
        self._stream = stream_name or cfg.kinesis_stream_name
        self._batch_size = cfg.kinesis_batch_size
        self._iterator_type = cfg.kinesis_iterator_type
        self._kinesis = boto3.client("kinesis", region_name=cfg.aws_region)
        self._s3 = boto3.client("s3", region_name=cfg.aws_region)
        self._checkpoint_bucket = cfg.s3_processed_bucket
        self._checkpoint_prefix = cfg.s3_checkpoint_prefix
        self._handler = handler
        log.info("kinesis_consumer_init", stream=self._stream)

    # ── Public API ────────────────────────────────────────────────────────────

    def run(self, max_iterations: int | None = None) -> None:
        """Start the polling loop across all shards."""
        shard_ids = self._list_shards()
        log.info("consumer_starting", shard_count=len(shard_ids))

        iteration = 0
        while max_iterations is None or iteration < max_iterations:
            for shard_id in shard_ids:
                records = self._poll_shard(shard_id)
                if records and self._handler:
                    self._handler(records)
            iteration += 1
            time.sleep(1)  # Kinesis allows 5 GetRecords calls/shard/sec; stay well under

    # ── Internal ──────────────────────────────────────────────────────────────

    def _list_shards(self) -> list[str]:
        paginator = self._kinesis.get_paginator("list_shards")
        shard_ids: list[str] = []
        for page in paginator.paginate(StreamName=self._stream):
            shard_ids.extend(s["ShardId"] for s in page["Shards"])
        return shard_ids

    def _get_iterator(self, shard_id: str) -> str:
        checkpoint = self._load_checkpoint(shard_id)
        if checkpoint:
            resp = self._kinesis.get_shard_iterator(
                StreamName=self._stream,
                ShardId=shard_id,
                ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                StartingSequenceNumber=checkpoint.sequence_number,
            )
        else:
            resp = self._kinesis.get_shard_iterator(
                StreamName=self._stream,
                ShardId=shard_id,
                ShardIteratorType=self._iterator_type,
            )
        return resp["ShardIterator"]

    @retry(wait=wait_exponential(min=1, max=10), stop=stop_after_attempt(3))
    def _poll_shard(self, shard_id: str) -> list[TransactionRecord]:
        iterator = self._get_iterator(shard_id)
        response = self._kinesis.get_records(ShardIterator=iterator, Limit=self._batch_size)

        raw_records = response.get("Records", [])
        if not raw_records:
            return []

        transactions: list[TransactionRecord] = []
        last_seq: str | None = None

        for rec in raw_records:
            try:
                data = json.loads(rec["Data"].decode("utf-8"))
                txn = TransactionRecord.model_validate(data)
                transactions.append(txn)
                last_seq = rec["SequenceNumber"]
            except Exception as exc:
                log.error("record_parse_error", error=str(exc), sequence=rec.get("SequenceNumber"))

        if last_seq:
            self._save_checkpoint(shard_id, last_seq)

        metrics.put_metric("KinesisRecordsConsumed", len(transactions))
        log.debug("shard_polled", shard=shard_id, records=len(transactions))
        return transactions

    def _checkpoint_key(self, shard_id: str) -> str:
        return f"{self._checkpoint_prefix}/{self._stream}/{shard_id}.json"

    def _save_checkpoint(self, shard_id: str, sequence_number: str) -> None:
        cp = ShardCheckpoint(
            shard_id=shard_id,
            sequence_number=sequence_number,
            last_updated=datetime.now(timezone.utc).isoformat(),
        )
        self._s3.put_object(
            Bucket=self._checkpoint_bucket,
            Key=self._checkpoint_key(shard_id),
            Body=json.dumps(cp.__dict__).encode(),
            ContentType="application/json",
        )

    def _load_checkpoint(self, shard_id: str) -> ShardCheckpoint | None:
        try:
            resp = self._s3.get_object(
                Bucket=self._checkpoint_bucket,
                Key=self._checkpoint_key(shard_id),
            )
            data = json.loads(resp["Body"].read())
            return ShardCheckpoint(**data)
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                return None
            raise
