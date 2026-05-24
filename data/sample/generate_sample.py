"""Generate synthetic transaction records for local development and testing.

Usage: python data/sample/generate_sample.py --count 1000 --output data/sample/transactions.json
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from ingestion.schema import (
    CardNetwork,
    DeviceInfo,
    MerchantInfo,
    TransactionRecord,
    TransactionType,
)

_MERCHANTS = [
    ("merch-001", "Amazon", "5999", "Seattle", "US"),
    ("merch-002", "Walmart", "5411", "Bentonville", "US"),
    ("merch-003", "Apple Store", "5734", "Cupertino", "US"),
    ("merch-004", "Shell Gas", "5541", "Houston", "US"),
    ("merch-005", "Hilton Hotels", "7011", "McLean", "US"),
    ("merch-006", "Emirates Airlines", "4511", "Dubai", "AE"),
    ("merch-007", "Casino Royale", "7995", "Las Vegas", "US"),
    ("merch-008", "ATM Berlin", "6011", "Berlin", "DE"),
]

_TRANSACTION_TYPES = list(TransactionType)
_CARD_NETWORKS = list(CardNetwork)


def generate_transaction(fraud_rate: float = 0.02) -> TransactionRecord:
    is_fraud = random.random() < fraud_rate

    if is_fraud:
        merchant = random.choice([m for m in _MERCHANTS if m[2] in ("7995", "6011")])
        amount = Decimal(str(round(random.uniform(2000, 50000), 2)))
        txn_type = random.choice([TransactionType.CASH_ADVANCE, TransactionType.ATM_WITHDRAWAL])
        country = random.choice(["IR", "KP", "DE", "RU"])
        merchant = (merchant[0], merchant[1], merchant[2], merchant[3], country)
        hour = random.choice([1, 2, 3, 23])
    else:
        merchant = random.choice(_MERCHANTS)
        amount = Decimal(str(round(random.uniform(5, 3000), 2)))
        txn_type = random.choice(_TRANSACTION_TYPES)
        hour = random.randint(7, 22)

    base_time = datetime.now(timezone.utc) - timedelta(
        days=random.randint(0, 30),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
    )
    base_time = base_time.replace(hour=hour)

    return TransactionRecord(
        transaction_id=str(uuid.uuid4()),
        account_id=f"acct-{random.randint(1000, 9999):04d}",
        card_token=f"tok_{uuid.uuid4().hex[:16]}",
        transaction_type=txn_type,
        card_network=random.choice(_CARD_NETWORKS),
        amount=amount,
        currency=random.choice(["USD", "EUR", "GBP", "JPY", "AED"]),
        usd_amount=amount,
        transaction_ts=base_time,
        merchant=MerchantInfo(
            merchant_id=merchant[0],
            merchant_name=merchant[1],
            mcc_code=merchant[2],
            city=merchant[3],
            country=merchant[4],
        ),
        device=DeviceInfo(
            device_id=f"dev-{uuid.uuid4().hex[:8]}",
            ip_address=f"{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}",
            latitude=round(random.uniform(-90, 90), 6),
            longitude=round(random.uniform(-180, 180), 6),
        ),
        source_system="GENERATOR",
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--output", default="data/sample/transactions.json")
    parser.add_argument("--fraud-rate", type=float, default=0.02)
    args = parser.parse_args()

    records = [generate_transaction(args.fraud_rate) for _ in range(args.count)]
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w") as f:
        for r in records:
            f.write(json.dumps(r.to_kinesis_dict()) + "\n")

    print(f"Generated {args.count} transactions → {output_path}")
    fraud_count = sum(1 for r in records if r.is_flagged)
    print(f"Flagged (fraud): {fraud_count} ({fraud_count/args.count*100:.1f}%)")


if __name__ == "__main__":
    main()
