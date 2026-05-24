"""Shared pytest fixtures."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from decimal import Decimal

import pytest

# Point to dev settings before any imports that call get_settings()
os.environ.setdefault("ENVIRONMENT", "dev")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")

from ingestion.schema import (
    CardNetwork,
    DeviceInfo,
    MerchantInfo,
    TransactionRecord,
    TransactionType,
)


@pytest.fixture
def sample_transaction() -> TransactionRecord:
    return TransactionRecord(
        transaction_id="txn-001",
        account_id="acct-abc-123",
        card_token="tok_test_4242424242424242",
        transaction_type=TransactionType.PURCHASE,
        card_network=CardNetwork.VISA,
        amount=Decimal("150.00"),
        currency="USD",
        usd_amount=Decimal("150.00"),
        transaction_ts=datetime(2024, 6, 15, 14, 30, 0, tzinfo=timezone.utc),
        merchant=MerchantInfo(
            merchant_id="merch-001",
            merchant_name="Amazon",
            mcc_code="5999",
            city="Seattle",
            country="US",
        ),
        device=DeviceInfo(
            device_id="dev-001",
            ip_address="192.168.1.1",
            latitude=47.6062,
            longitude=-122.3321,
        ),
    )


@pytest.fixture
def high_risk_transaction() -> TransactionRecord:
    return TransactionRecord(
        transaction_id="txn-fraud-001",
        account_id="acct-xyz-999",
        card_token="tok_test_9999999999999999",
        transaction_type=TransactionType.CASH_ADVANCE,
        card_network=CardNetwork.MASTERCARD,
        amount=Decimal("15000.00"),
        currency="USD",
        usd_amount=Decimal("15000.00"),
        transaction_ts=datetime(2024, 6, 15, 2, 15, 0, tzinfo=timezone.utc),
        merchant=MerchantInfo(
            merchant_id="merch-atm-001",
            merchant_name="ATM Machine",
            mcc_code="6011",  # cash disbursement — high risk MCC
            city="Tehran",
            country="IR",  # restricted country
        ),
    )


@pytest.fixture
def spark_session():
    """Local SparkSession for unit tests — uses in-memory mode."""
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("citi-test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()
