"""Canonical transaction schema shared by producer, consumer, and ETL.

Using pydantic for parse-time validation so bad records are rejected at the
ingestion boundary rather than silently corrupted downstream.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Annotated

from pydantic import BaseModel, Field, field_validator, model_validator


class TransactionType(str, Enum):
    PURCHASE = "PURCHASE"
    REFUND = "REFUND"
    CASH_ADVANCE = "CASH_ADVANCE"
    BALANCE_TRANSFER = "BALANCE_TRANSFER"
    WIRE_TRANSFER = "WIRE_TRANSFER"
    ACH = "ACH"
    ATM_WITHDRAWAL = "ATM_WITHDRAWAL"


class CardNetwork(str, Enum):
    VISA = "VISA"
    MASTERCARD = "MASTERCARD"
    AMEX = "AMEX"
    DISCOVER = "DISCOVER"
    UNIONPAY = "UNIONPAY"


class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    AUTHORIZED = "AUTHORIZED"
    SETTLED = "SETTLED"
    DECLINED = "DECLINED"
    REVERSED = "REVERSED"
    FLAGGED = "FLAGGED"


class MerchantInfo(BaseModel):
    merchant_id: str
    merchant_name: str
    mcc_code: str = Field(description="ISO 18245 merchant category code")
    city: str
    country: str = Field(min_length=2, max_length=3, description="ISO 3166-1 alpha-2/3")
    postal_code: str | None = None


class DeviceInfo(BaseModel):
    device_id: str | None = None
    ip_address: str | None = None
    user_agent: str | None = None
    # Geolocation at time of swipe / tap
    latitude: float | None = Field(default=None, ge=-90.0, le=90.0)
    longitude: float | None = Field(default=None, ge=-180.0, le=180.0)


class TransactionRecord(BaseModel):
    """Single financial transaction record — the unit of work for the pipeline."""

    transaction_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    account_id: str
    card_token: str = Field(description="PCI-DSS tokenised card number")
    transaction_type: TransactionType
    card_network: CardNetwork
    status: TransactionStatus = TransactionStatus.PENDING

    amount: Decimal = Field(gt=Decimal("0"), description="Transaction amount in base currency")
    currency: str = Field(min_length=3, max_length=3, description="ISO 4217 currency code")
    usd_amount: Decimal | None = Field(default=None, description="Normalised USD equivalent")

    transaction_ts: datetime = Field(description="UTC timestamp when transaction was initiated")
    processing_ts: datetime | None = None

    merchant: MerchantInfo
    device: DeviceInfo = Field(default_factory=DeviceInfo)

    # Risk signals — populated by fraud detection layer
    fraud_score: float | None = Field(default=None, ge=0.0, le=1.0)
    risk_tier: str | None = None  # LOW / MEDIUM / HIGH / CRITICAL
    is_flagged: bool = False

    # Lineage
    source_system: str = "KINESIS"
    pipeline_version: str = "1.0.0"
    ingestion_ts: datetime | None = None

    @field_validator("currency")
    @classmethod
    def currency_uppercase(cls, v: str) -> str:
        return v.upper()

    @model_validator(mode="after")
    def flag_high_risk(self) -> "TransactionRecord":
        if self.fraud_score is not None and self.fraud_score >= 0.75:
            self.is_flagged = True
            self.status = TransactionStatus.FLAGGED
        return self

    def to_kinesis_dict(self) -> dict:
        return self.model_dump(mode="json")


# Spark-compatible schema string for reference
TRANSACTION_SPARK_SCHEMA = """
    transaction_id STRING NOT NULL,
    account_id STRING NOT NULL,
    card_token STRING NOT NULL,
    transaction_type STRING NOT NULL,
    card_network STRING NOT NULL,
    status STRING NOT NULL,
    amount DECIMAL(18,4) NOT NULL,
    currency STRING NOT NULL,
    usd_amount DECIMAL(18,4),
    transaction_ts TIMESTAMP NOT NULL,
    processing_ts TIMESTAMP,
    merchant_id STRING NOT NULL,
    merchant_name STRING NOT NULL,
    mcc_code STRING NOT NULL,
    merchant_city STRING NOT NULL,
    merchant_country STRING NOT NULL,
    merchant_postal_code STRING,
    device_id STRING,
    ip_address STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    fraud_score DOUBLE,
    risk_tier STRING,
    is_flagged BOOLEAN NOT NULL,
    source_system STRING NOT NULL,
    pipeline_version STRING NOT NULL,
    ingestion_ts TIMESTAMP
"""
