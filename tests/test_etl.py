"""Tests for ETL transformations — run against a local SparkSession."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F


@pytest.mark.usefixtures("spark_session")
class TestTransformations:
    def test_flatten_nested_columns(self, spark_session):
        from etl.transformations import flatten_nested_columns
        from pyspark.sql.types import StringType, StructField, StructType

        schema = StructType([
            StructField("merchant", StructType([
                StructField("merchant_id", StringType()),
                StructField("merchant_name", StringType()),
                StructField("mcc_code", StringType()),
                StructField("city", StringType()),
                StructField("country", StringType()),
                StructField("postal_code", StringType()),
            ])),
            StructField("device", StructType([
                StructField("device_id", StringType()),
                StructField("ip_address", StringType()),
                StructField("latitude", StringType()),
                StructField("longitude", StringType()),
            ])),
        ])
        row = Row(
            merchant=Row(
                merchant_id="m1", merchant_name="Shop", mcc_code="5999",
                city="NY", country="US", postal_code=None
            ),
            device=Row(device_id="d1", ip_address="1.1.1.1", latitude=None, longitude=None),
        )
        df = spark_session.createDataFrame([row], schema=schema)
        result = flatten_nested_columns(df)

        assert "merchant_id" in result.columns
        assert "merchant" not in result.columns
        assert result.collect()[0]["merchant_id"] == "m1"

    def test_add_time_partitions(self, spark_session):
        from etl.transformations import add_time_partitions
        from pyspark.sql.types import StringType, StructField, StructType, TimestampType

        schema = StructType([StructField("transaction_ts", TimestampType())])
        ts = datetime(2024, 6, 15, 14, 30, 0, tzinfo=timezone.utc)
        df = spark_session.createDataFrame([Row(transaction_ts=ts)], schema=schema)
        result = add_time_partitions(df)

        row = result.collect()[0]
        assert row["txn_year"] == 2024
        assert row["txn_month"] == 6
        assert row["txn_day"] == 15
        assert row["txn_hour"] == 14

    def test_deduplicate_keeps_latest(self, spark_session):
        from etl.transformations import deduplicate
        from pyspark.sql.types import StringType, StructField, StructType, TimestampType

        schema = StructType([
            StructField("transaction_id", StringType()),
            StructField("ingestion_ts", TimestampType()),
        ])
        t1 = datetime(2024, 1, 1, 10, 0, 0)
        t2 = datetime(2024, 1, 1, 11, 0, 0)
        rows = [
            Row(transaction_id="txn-001", ingestion_ts=t1),
            Row(transaction_id="txn-001", ingestion_ts=t2),  # duplicate, newer
            Row(transaction_id="txn-002", ingestion_ts=t1),
        ]
        df = spark_session.createDataFrame(rows, schema=schema)
        result = deduplicate(df)

        assert result.count() == 2
        txn1 = result.filter(F.col("transaction_id") == "txn-001").collect()[0]
        assert txn1["ingestion_ts"] == t2

    def test_tag_high_value(self, spark_session):
        from etl.transformations import tag_high_value_transactions
        from pyspark.sql.types import DoubleType, StructField, StructType

        schema = StructType([StructField("usd_amount", DoubleType())])
        df = spark_session.createDataFrame(
            [Row(usd_amount=500.0), Row(usd_amount=15000.0)], schema=schema
        )
        result = tag_high_value_transactions(df)
        rows = {r["usd_amount"]: r["is_high_value"] for r in result.collect()}
        assert rows[500.0] is False
        assert rows[15000.0] is True
