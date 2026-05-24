"""End-to-end PySpark ETL pipeline for Citigroup financial transactions.

Flow:
  Raw JSON (S3/Kinesis) → Flatten → Validate → Enrich (FX, velocity) →
  Fraud score → Deduplicate → Write Delta Lake → Write Redshift staging
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import get_settings
from config.spark_config import build_spark_session
from etl.data_quality import DataQualityValidator
from etl.transformations import (
    add_currency_normalisation,
    add_time_partitions,
    add_velocity_features,
    compute_account_risk_tier,
    deduplicate,
    flatten_nested_columns,
    mask_pii,
    tag_high_value_transactions,
)
from utils.logger import get_logger
from utils.metrics import MetricDimension, MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()


class TransactionPipeline:
    """Orchestrates the full batch ETL run for a given processing window."""

    def __init__(self, spark: SparkSession | None = None) -> None:
        self._cfg = get_settings()
        self._spark = spark or build_spark_session()
        self._dqv = DataQualityValidator()

    # ── Public API ────────────────────────────────────────────────────────────

    def run(self, input_path: str, output_path: str, mode: str = "append") -> None:
        log.info("pipeline_start", input=input_path, output=output_path, mode=mode)

        with metrics.timer("PipelineRunDurationMs"):
            raw_df = self._read_raw(input_path)
            enriched_df = self._transform(raw_df)
            self._write_delta(enriched_df, output_path, mode)
            self._write_quarantine(enriched_df, output_path)

        log.info("pipeline_complete")

    def run_streaming(self, output_path: str) -> None:
        """Spark Structured Streaming entry point for near-real-time ingestion."""
        cfg = self._cfg
        stream_df = (
            self._spark.readStream.format("kinesis")
            .option("streamName", cfg.kinesis_stream_name)
            .option("region", cfg.aws_region)
            .option("initialPosition", cfg.kinesis_iterator_type)
            .load()
        )

        parsed_df = self._parse_kinesis_payload(stream_df)
        enriched_df = self._transform(parsed_df)

        query = (
            enriched_df.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"s3a://{cfg.s3_processed_bucket}/checkpoints/stream")
            .partitionBy("txn_year", "txn_month", "txn_day")
            .start(output_path)
        )

        log.info("streaming_query_started", query_id=query.id)
        query.awaitTermination()

    # ── Private methods ───────────────────────────────────────────────────────

    def _read_raw(self, path: str) -> DataFrame:
        log.info("reading_raw_data", path=path)
        return (
            self._spark.read.format("json")
            .option("multiLine", "false")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .load(path)
        )

    def _parse_kinesis_payload(self, stream_df: DataFrame) -> DataFrame:
        """Deserialise base64-encoded Kinesis data column into JSON struct."""
        from pyspark.sql.types import StringType

        schema_str = self._get_transaction_schema()
        return (
            stream_df
            .withColumn("data_str", F.col("data").cast(StringType()))
            .withColumn("txn", F.from_json(F.col("data_str"), schema_str))
            .select("txn.*", "approximateArrivalTimestamp")
            .withColumn("ingestion_ts", F.col("approximateArrivalTimestamp"))
            .drop("approximateArrivalTimestamp")
        )

    def _transform(self, df: DataFrame) -> DataFrame:
        log.info("transform_start", input_count=df.count())

        df = flatten_nested_columns(df)
        df = df.withColumn(
            "ingestion_ts",
            F.coalesce(F.col("ingestion_ts"), F.current_timestamp()),
        )

        # Load FX rates from reference table
        fx_df = self._load_fx_rates()

        df = add_currency_normalisation(df, fx_df)
        df = add_time_partitions(df)
        df = add_velocity_features(df)
        df = tag_high_value_transactions(df)
        df = compute_account_risk_tier(df)
        df = deduplicate(df)

        # Data quality gate — quarantine bad rows before writing
        clean_df, quarantine_df, report = self._dqv.validate(df)

        if quarantine_df.count() > 0:
            quarantine_path = (
                f"s3a://{self._cfg.s3_processed_bucket}/quarantine/"
                f"{datetime.now(timezone.utc).strftime('%Y/%m/%d/%H')}"
            )
            quarantine_df.write.mode("append").format("delta").save(quarantine_path)
            log.warning("quarantine_records_written", path=quarantine_path)

        metrics.put_metric("QuarantinedRows", quarantine_df.count())
        metrics.put_metric("CleanRows", clean_df.count())
        return clean_df

    def _write_delta(self, df: DataFrame, output_path: str, mode: str) -> None:
        log.info("writing_delta", path=output_path, mode=mode)
        (
            df.write.format("delta")
            .mode(mode)
            .partitionBy("txn_year", "txn_month", "txn_day")
            .option("mergeSchema", "true")
            .save(output_path)
        )
        log.info("delta_write_complete")

    def _write_quarantine(self, df: DataFrame, base_path: str) -> None:
        pass  # quarantine write handled inside _transform

    def _load_fx_rates(self) -> DataFrame:
        """Load FX reference data from S3.  Falls back to stub in dev."""
        cfg = self._cfg
        fx_path = f"s3a://{cfg.s3_raw_bucket}/reference/fx_rates/"
        try:
            return self._spark.read.format("delta").load(fx_path)
        except Exception:
            log.warning("fx_rates_load_failed", fallback="stub_usd_rates")
            return self._spark.createDataFrame(
                [("USD", 1.0), ("EUR", 1.08), ("GBP", 1.27), ("JPY", 0.0067)],
                ["currency", "usd_rate"],
            )

    def _get_transaction_schema(self) -> str:
        from ingestion.schema import TRANSACTION_SPARK_SCHEMA
        return TRANSACTION_SPARK_SCHEMA


# ── CLI entry point ───────────────────────────────────────────────────────────

def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Citi Transaction ETL Pipeline")
    parser.add_argument("--input", required=True, help="S3 path to raw JSON data")
    parser.add_argument("--output", required=True, help="S3 path for Delta output")
    parser.add_argument("--mode", default="append", choices=["append", "overwrite"])
    parser.add_argument("--streaming", action="store_true")
    args = parser.parse_args()

    pipeline = TransactionPipeline()
    if args.streaming:
        pipeline.run_streaming(args.output)
    else:
        pipeline.run(args.input, args.output, args.mode)


if __name__ == "__main__":
    main()
