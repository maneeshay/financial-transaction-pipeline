"""Redshift sink — loads enriched transaction data via S3 COPY.

The COPY command is orders of magnitude faster than individual INSERTs for
bulk loads. We stage data to S3 as Parquet, generate a manifest, then issue
a COPY with UPSERT semantics (DELETE+INSERT in a transaction).
"""
from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator

import boto3
import redshift_connector
from pyspark.sql import DataFrame

from config.settings import get_settings
from sink.redshift_schema import CREATE_FRAUD_ALERTS_TABLE, CREATE_SCHEMA, CREATE_TRANSACTIONS_TABLE, UPSERT_TRANSACTION
from utils.logger import get_logger
from utils.metrics import MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()


class RedshiftWriter:
    """Write a Spark DataFrame to Redshift using the S3 COPY pattern."""

    def __init__(self) -> None:
        self._cfg = get_settings()
        self._s3 = boto3.client("s3", region_name=self._cfg.aws_region)

    # ── Public API ────────────────────────────────────────────────────────────

    def write(self, df: DataFrame, table: str | None = None) -> int:
        """Stage DataFrame to S3, issue COPY, return rows written."""
        target_table = table or f"{self._cfg.redshift_schema}.transactions"
        run_id = str(uuid.uuid4())[:8]
        s3_stage_prefix = (
            f"s3://{self._cfg.s3_processed_bucket}/redshift-stage/{run_id}/"
        )

        log.info("redshift_write_start", table=target_table, stage=s3_stage_prefix)
        row_count = df.count()

        with metrics.timer("RedshiftWriteDurationMs"):
            self._stage_to_s3(df, s3_stage_prefix)
            manifest_uri = self._create_manifest(s3_stage_prefix, run_id)
            self._copy_to_redshift(manifest_uri, target_table)

        metrics.put_metric("RedshiftRowsWritten", row_count)
        log.info("redshift_write_complete", table=target_table, rows=row_count)
        return row_count

    def apply_ddl(self) -> None:
        """Create schema and tables if they don't exist."""
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_SCHEMA)
                cur.execute(CREATE_TRANSACTIONS_TABLE)
                cur.execute(CREATE_FRAUD_ALERTS_TABLE)
            conn.commit()
        log.info("redshift_ddl_applied")

    # ── Internal ──────────────────────────────────────────────────────────────

    def _stage_to_s3(self, df: DataFrame, s3_prefix: str) -> None:
        """Write DataFrame as Parquet files to the S3 staging prefix."""
        (
            df.repartition(max(1, df.count() // self._cfg.redshift_copy_batch_size + 1))
            .write.format("parquet")
            .option("compression", "snappy")
            .mode("overwrite")
            .save(s3_prefix)
        )

    def _create_manifest(self, s3_prefix: str, run_id: str) -> str:
        """List staged Parquet files and write a Redshift COPY manifest."""
        bucket = self._cfg.s3_processed_bucket
        prefix = s3_prefix.replace(f"s3://{bucket}/", "")

        paginator = self._s3.get_paginator("list_objects_v2")
        entries = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".parquet") or obj["Key"].endswith(".snappy.parquet"):
                    entries.append(
                        {"url": f"s3://{bucket}/{obj['Key']}", "mandatory": True}
                    )

        manifest = {"entries": entries}
        manifest_key = f"redshift-manifests/{run_id}/manifest.json"
        self._s3.put_object(
            Bucket=bucket,
            Key=manifest_key,
            Body=json.dumps(manifest).encode(),
            ContentType="application/json",
        )
        return f"s3://{bucket}/{manifest_key}"

    def _copy_to_redshift(self, manifest_uri: str, table: str) -> None:
        """Issue the COPY command inside a DELETE+INSERT upsert transaction."""
        sql = UPSERT_TRANSACTION.format(
            s3_manifest=manifest_uri,
            iam_role=self._cfg.redshift_iam_role,
        )
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.commit()
        log.info("redshift_copy_complete", manifest=manifest_uri, table=table)

    @contextmanager
    def _get_connection(self) -> Generator[redshift_connector.Connection, None, None]:
        cfg = self._cfg
        conn = redshift_connector.connect(
            host=cfg.redshift_host,
            database=cfg.redshift_database,
            port=cfg.redshift_port,
            user=cfg.redshift_user,
            password=cfg.redshift_password.get_secret_value(),
            ssl=True,
            sslmode="verify-full",
            timeout=30,
        )
        try:
            yield conn
        finally:
            conn.close()
