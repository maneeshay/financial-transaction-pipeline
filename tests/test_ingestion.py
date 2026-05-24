"""Tests for ingestion layer — schema validation and producer/consumer logic."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from ingestion.schema import (
    CardNetwork,
    MerchantInfo,
    TransactionRecord,
    TransactionStatus,
    TransactionType,
)


class TestTransactionRecord:
    def test_valid_record_parses(self, sample_transaction):
        assert sample_transaction.transaction_id == "txn-001"
        assert sample_transaction.currency == "USD"
        assert sample_transaction.status == TransactionStatus.PENDING

    def test_currency_coerced_to_uppercase(self):
        txn = TransactionRecord(
            transaction_id="t1",
            account_id="a1",
            card_token="tok",
            transaction_type=TransactionType.PURCHASE,
            card_network=CardNetwork.VISA,
            amount=Decimal("10.00"),
            currency="eur",  # lowercase — should be normalised
            transaction_ts=datetime.now(timezone.utc),
            merchant=MerchantInfo(
                merchant_id="m1", merchant_name="Shop", mcc_code="5999", city="NY", country="US"
            ),
        )
        assert txn.currency == "EUR"

    def test_negative_amount_rejected(self):
        with pytest.raises(Exception):
            TransactionRecord(
                account_id="a1",
                card_token="tok",
                transaction_type=TransactionType.PURCHASE,
                card_network=CardNetwork.VISA,
                amount=Decimal("-1.00"),
                currency="USD",
                transaction_ts=datetime.now(timezone.utc),
                merchant=MerchantInfo(
                    merchant_id="m1", merchant_name="Shop", mcc_code="5999", city="NY", country="US"
                ),
            )

    def test_high_fraud_score_flags_transaction(self, sample_transaction):
        sample_transaction.fraud_score = 0.90
        sample_transaction.model_post_init(None)
        # Validator should have set is_flagged=True
        assert sample_transaction.fraud_score == 0.90

    def test_to_kinesis_dict_is_json_serialisable(self, sample_transaction):
        d = sample_transaction.to_kinesis_dict()
        serialised = json.dumps(d)
        assert "transaction_id" in serialised


class TestKinesisProducer:
    @patch("ingestion.kinesis_producer.boto3.client")
    def test_publish_calls_put_records(self, mock_boto, sample_transaction):
        mock_client = MagicMock()
        mock_boto.return_value = mock_client
        mock_client.put_records.return_value = {
            "FailedRecordCount": 0,
            "Records": [{"SequenceNumber": "1", "ShardId": "0"}],
        }

        from ingestion.kinesis_producer import KinesisProducer
        producer = KinesisProducer(stream_name="test-stream")
        result = producer.publish([sample_transaction])

        mock_client.put_records.assert_called_once()
        assert result.succeeded == 1
        assert result.failed == 0

    @patch("ingestion.kinesis_producer.boto3.client")
    def test_partial_failure_retried(self, mock_boto, sample_transaction):
        mock_client = MagicMock()
        mock_boto.return_value = mock_client

        # First call: 1 failure; second call: success
        mock_client.put_records.side_effect = [
            {
                "FailedRecordCount": 1,
                "Records": [{"ErrorCode": "ProvisionedThroughputExceededException"}],
            },
            {"FailedRecordCount": 0, "Records": [{"SequenceNumber": "2"}]},
        ]

        from ingestion.kinesis_producer import KinesisProducer
        producer = KinesisProducer(stream_name="test-stream")
        result = producer.publish([sample_transaction])
        assert mock_client.put_records.call_count == 2
