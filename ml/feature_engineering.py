"""Feature engineering for fraud detection.

Produces a flat numpy/pandas feature matrix from raw transaction fields.
Designed to run both offline (batch, in PySpark via pandas UDF) and online
(real-time, called directly on a single TransactionRecord).
"""
from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.preprocessing import LabelEncoder

# Ordered list of features the model was trained on — must not change order
FEATURE_NAMES = [
    "usd_amount",
    "txn_count_1h",
    "txn_amount_sum_1h",
    "txn_amount_avg_1h",
    "txn_count_24h",
    "txn_amount_sum_24h",
    "distinct_merchants_24h",
    "distinct_countries_24h",
    "is_weekend",
    "txn_hour",
    "is_high_value",
    "transaction_type_enc",
    "card_network_enc",
    "mcc_code_enc",
    "merchant_country_enc",
    "amount_zscore",
    "velocity_spike",
    "cross_border",
    "night_transaction",
    "rapid_succession",
]

# MCC codes commonly associated with fraud (cash-equivalent / high-risk)
HIGH_RISK_MCC = {"6011", "6010", "7995", "9222", "9311", "5912", "5122"}

_TRANSACTION_TYPE_MAP = {
    "PURCHASE": 0,
    "REFUND": 1,
    "CASH_ADVANCE": 2,
    "BALANCE_TRANSFER": 3,
    "WIRE_TRANSFER": 4,
    "ACH": 5,
    "ATM_WITHDRAWAL": 6,
}
_NETWORK_MAP = {"VISA": 0, "MASTERCARD": 1, "AMEX": 2, "DISCOVER": 3, "UNIONPAY": 4}


def engineer_features(record: dict) -> np.ndarray:
    """Convert a single transaction dict to a 1-D feature vector."""
    ts = _parse_ts(record.get("transaction_ts"))
    hour = ts.hour if ts else 12
    is_weekend = int(ts.weekday() >= 5) if ts else 0

    usd_amount = float(record.get("usd_amount") or record.get("amount") or 0.0)
    txn_count_1h = float(record.get("txn_count_1h") or 1)
    sum_1h = float(record.get("txn_amount_sum_1h") or usd_amount)
    avg_1h = float(record.get("txn_amount_avg_1h") or usd_amount)
    txn_count_24h = float(record.get("txn_count_24h") or 1)
    sum_24h = float(record.get("txn_amount_sum_24h") or usd_amount)
    distinct_merchants = float(record.get("distinct_merchants_24h") or 1)
    distinct_countries = float(record.get("distinct_countries_24h") or 1)

    is_high_value = int(usd_amount >= 10_000)
    txn_type_enc = _TRANSACTION_TYPE_MAP.get(record.get("transaction_type", ""), 0)
    network_enc = _NETWORK_MAP.get(record.get("card_network", ""), 0)

    mcc = record.get("mcc_code", "0000")
    # High-risk MCCs get a boosted encoding value
    mcc_enc = int(mcc) if mcc.isdigit() else 0
    is_high_risk_mcc = int(mcc in HIGH_RISK_MCC)

    country = record.get("merchant_country", "US")
    account_country = record.get("account_country", "US")
    cross_border = int(country != account_country)

    # z-score relative to last-24h average (simple approximation)
    avg_24h = sum_24h / txn_count_24h if txn_count_24h > 0 else usd_amount
    std_24h = max(avg_24h * 0.3, 1.0)  # rough std estimate; replaced by real stats in batch
    amount_zscore = (usd_amount - avg_24h) / std_24h

    # Velocity spike: current 1h count vs expected 1h rate from 24h window
    expected_per_hour = txn_count_24h / 24.0
    velocity_spike = txn_count_1h / max(expected_per_hour, 0.1)

    night_transaction = int(hour < 6 or hour >= 22)
    rapid_succession = int(txn_count_1h > 5)

    features = np.array(
        [
            usd_amount,
            txn_count_1h,
            sum_1h,
            avg_1h,
            txn_count_24h,
            sum_24h,
            distinct_merchants,
            distinct_countries,
            is_weekend,
            hour,
            is_high_value,
            txn_type_enc,
            network_enc,
            mcc_enc,
            0,  # merchant_country_enc — requires fitted encoder; set to 0 online
            amount_zscore,
            velocity_spike,
            cross_border,
            night_transaction,
            rapid_succession,
        ],
        dtype=np.float32,
    )
    return features


def engineer_features_batch(df: pd.DataFrame) -> pd.DataFrame:
    """Vectorised feature engineering for a pandas DataFrame (used in batch training)."""
    df = df.copy()

    df["transaction_ts"] = pd.to_datetime(df["transaction_ts"], utc=True)
    df["txn_hour"] = df["transaction_ts"].dt.hour
    df["is_weekend"] = (df["transaction_ts"].dt.weekday >= 5).astype(int)
    df["night_transaction"] = (
        (df["txn_hour"] < 6) | (df["txn_hour"] >= 22)
    ).astype(int)

    df["usd_amount"] = df.get("usd_amount", df["amount"]).fillna(df["amount"]).astype(float)
    df["is_high_value"] = (df["usd_amount"] >= 10_000).astype(int)

    df["transaction_type_enc"] = df["transaction_type"].map(_TRANSACTION_TYPE_MAP).fillna(0)
    df["card_network_enc"] = df["card_network"].map(_NETWORK_MAP).fillna(0)
    df["mcc_code_enc"] = pd.to_numeric(df["mcc_code"], errors="coerce").fillna(0)

    le = LabelEncoder()
    df["merchant_country_enc"] = le.fit_transform(df["merchant_country"].fillna("US"))

    df["cross_border"] = (
        df["merchant_country"] != df.get("account_country", pd.Series("US", index=df.index))
    ).astype(int)

    df["txn_count_1h"] = df.get("txn_count_1h", pd.Series(1, index=df.index)).fillna(1)
    df["txn_amount_sum_1h"] = df.get("txn_amount_sum_1h", df["usd_amount"]).fillna(df["usd_amount"])
    df["txn_amount_avg_1h"] = df.get("txn_amount_avg_1h", df["usd_amount"]).fillna(df["usd_amount"])
    df["txn_count_24h"] = df.get("txn_count_24h", pd.Series(1, index=df.index)).fillna(1)
    df["txn_amount_sum_24h"] = df.get("txn_amount_sum_24h", df["usd_amount"]).fillna(df["usd_amount"])
    df["distinct_merchants_24h"] = df.get("distinct_merchants_24h", pd.Series(1, index=df.index)).fillna(1)
    df["distinct_countries_24h"] = df.get("distinct_countries_24h", pd.Series(1, index=df.index)).fillna(1)

    avg_24h = df["txn_amount_sum_24h"] / df["txn_count_24h"].clip(lower=1)
    std_24h = (avg_24h * 0.3).clip(lower=1.0)
    df["amount_zscore"] = (df["usd_amount"] - avg_24h) / std_24h

    expected_per_hour = df["txn_count_24h"] / 24.0
    df["velocity_spike"] = df["txn_count_1h"] / expected_per_hour.clip(lower=0.1)

    df["rapid_succession"] = (df["txn_count_1h"] > 5).astype(int)

    return df[FEATURE_NAMES]


def _parse_ts(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None
