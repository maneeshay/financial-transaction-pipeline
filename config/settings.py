"""Central configuration — loaded once at import time via pydantic-settings.

All secrets are injected through environment variables or AWS Secrets Manager;
no plaintext credentials should ever appear in this file.
"""
from __future__ import annotations

import functools
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── Environment ──────────────────────────────────────────────────────────
    environment: Literal["dev", "staging", "prod"] = "dev"
    app_name: str = "citi-txn-pipeline"
    log_level: str = "INFO"

    # ── AWS ──────────────────────────────────────────────────────────────────
    aws_region: str = "us-east-1"
    aws_account_id: str = Field(default="", description="12-digit AWS account ID")

    # ── Kinesis ───────────────────────────────────────────────────────────────
    kinesis_stream_name: str = "citi-transactions-stream"
    kinesis_shard_count: int = 4
    kinesis_consumer_name: str = "citi-txn-consumer"
    # Batch size for GetRecords — max 10 000, tune based on record size
    kinesis_batch_size: int = 500
    kinesis_iterator_type: str = "LATEST"  # or TRIM_HORIZON for replay

    # ── S3 ────────────────────────────────────────────────────────────────────
    s3_raw_bucket: str = "citi-txn-raw"
    s3_processed_bucket: str = "citi-txn-processed"
    s3_model_bucket: str = "citi-txn-models"
    s3_checkpoint_prefix: str = "checkpoints/kinesis"
    s3_glue_scripts_prefix: str = "glue-scripts"
    s3_temp_dir: str = "tmp/glue"

    # ── Glue ──────────────────────────────────────────────────────────────────
    glue_database_name: str = "citi_transactions_db"
    glue_raw_table: str = "raw_transactions"
    glue_enriched_table: str = "enriched_transactions"
    glue_job_name: str = "citi-txn-etl-job"
    glue_worker_type: str = "G.2X"
    glue_num_workers: int = 10
    glue_timeout_minutes: int = 60
    glue_iam_role: str = "arn:aws:iam::ACCOUNT:role/GlueETLRole"

    # ── Redshift ──────────────────────────────────────────────────────────────
    redshift_host: str = "citi-txn-cluster.ACCOUNT.us-east-1.redshift.amazonaws.com"
    redshift_port: int = 5439
    redshift_database: str = "transactions_dw"
    redshift_schema: str = "finance"
    redshift_user: str = "etl_user"
    redshift_password: SecretStr = Field(default=SecretStr(""), description="Injected at runtime")
    redshift_iam_role: str = "arn:aws:iam::ACCOUNT:role/RedshiftS3ReadRole"
    # Max rows written per COPY command before a new manifest is created
    redshift_copy_batch_size: int = 100_000

    # ── Spark ─────────────────────────────────────────────────────────────────
    spark_app_name: str = "CitiTransactionPipeline"
    spark_master: str = "local[*]"  # overridden in EMR/Glue to yarn
    spark_executor_memory: str = "8g"
    spark_driver_memory: str = "4g"
    spark_executor_cores: int = 4
    spark_shuffle_partitions: int = 200

    # ── ML / Fraud Detection ──────────────────────────────────────────────────
    mlflow_tracking_uri: str = "http://mlflow.internal:5000"
    mlflow_experiment_name: str = "citi-fraud-detection"
    fraud_model_name: str = "citi-fraud-xgb"
    fraud_threshold: float = 0.75  # probability above which a txn is flagged
    risk_score_high: float = 0.85
    risk_score_medium: float = 0.50
    feature_store_table: str = "feature_store.transaction_features"

    # ── Observability ─────────────────────────────────────────────────────────
    metrics_namespace: str = "Citi/TransactionPipeline"
    alert_sns_topic: str = "arn:aws:sns:us-east-1:ACCOUNT:citi-pipeline-alerts"
    enable_cloudwatch: bool = True


@functools.lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
