"""Build a SparkSession with all Citi pipeline configuration pre-applied."""
from __future__ import annotations

from pyspark.sql import SparkSession

from config.settings import get_settings


def build_spark_session(app_name: str | None = None) -> SparkSession:
    cfg = get_settings()
    name = app_name or cfg.spark_app_name

    builder = (
        SparkSession.builder.appName(name)
        .master(cfg.spark_master)
        # ── Memory ────────────────────────────────────────────────────────────
        .config("spark.executor.memory", cfg.spark_executor_memory)
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.executor.cores", str(cfg.spark_executor_cores))
        # ── Shuffle ───────────────────────────────────────────────────────────
        .config("spark.sql.shuffle.partitions", str(cfg.spark_shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # ── Delta Lake ────────────────────────────────────────────────────────
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # ── S3 (uses instance profile in production) ──────────────────────────
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{cfg.aws_region}.amazonaws.com")
        # ── Kryo serializer — faster than Java default ─────────────────────────
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryoserializer.buffer.max", "512m")
        # ── Checkpointing ────────────────────────────────────────────────────────
        .config(
            "spark.sql.streaming.checkpointLocation",
            f"s3a://{cfg.s3_processed_bucket}/{cfg.s3_checkpoint_prefix}",
        )
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
