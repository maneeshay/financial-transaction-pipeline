"""Tests for ML feature engineering and fraud detection."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import numpy as np
import pytest

from ml.feature_engineering import FEATURE_NAMES, engineer_features


class TestFeatureEngineering:
    def test_feature_vector_length(self, sample_transaction):
        vec = engineer_features(sample_transaction.model_dump())
        assert len(vec) == len(FEATURE_NAMES)

    def test_feature_dtype_is_float32(self, sample_transaction):
        vec = engineer_features(sample_transaction.model_dump())
        assert vec.dtype == np.float32

    def test_night_transaction_flag(self):
        record = {
            "transaction_ts": "2024-06-15T02:30:00+00:00",
            "usd_amount": 100.0,
            "amount": 100.0,
            "transaction_type": "PURCHASE",
            "card_network": "VISA",
            "mcc_code": "5999",
            "merchant_country": "US",
        }
        vec = engineer_features(record)
        # night_transaction is at index 18
        assert vec[FEATURE_NAMES.index("night_transaction")] == 1.0

    def test_cross_border_flag(self):
        record = {
            "transaction_ts": "2024-06-15T14:00:00+00:00",
            "usd_amount": 200.0,
            "amount": 200.0,
            "transaction_type": "PURCHASE",
            "card_network": "VISA",
            "mcc_code": "5999",
            "merchant_country": "FR",
            "account_country": "US",
        }
        vec = engineer_features(record)
        assert vec[FEATURE_NAMES.index("cross_border")] == 1.0


class TestFraudDetector:
    def test_stub_model_returns_low_scores(self, sample_transaction):
        from ml.fraud_detector import FraudDetector, _StubModel
        detector = FraudDetector.__new__(FraudDetector)
        detector._threshold = 0.75
        detector._high_threshold = 0.85
        detector._medium_threshold = 0.50
        detector._model_stage = "test"
        detector._model = _StubModel()

        result = detector.score(sample_transaction)
        assert result.fraud_score < 0.75
        assert result.is_fraud is False
        assert result.risk_tier == "LOW"

    def test_batch_scoring_length(self, sample_transaction, high_risk_transaction):
        from ml.fraud_detector import FraudDetector, _StubModel
        detector = FraudDetector.__new__(FraudDetector)
        detector._threshold = 0.75
        detector._high_threshold = 0.85
        detector._medium_threshold = 0.50
        detector._model_stage = "test"
        detector._model = _StubModel()

        results = detector.score_batch([sample_transaction, high_risk_transaction])
        assert len(results) == 2
        assert all(r.transaction_id for r in results)


class TestRiskScorer:
    def test_restricted_country_triggers_rule(self, high_risk_transaction):
        from ml.risk_scorer import RiskScorer
        scorer = RiskScorer()
        assessment = scorer.assess(high_risk_transaction, ml_fraud_score=0.3)
        assert "RESTRICTED_COUNTRY" in assessment.triggered_rules
        assert assessment.composite_score > 0.5

    def test_normal_transaction_low_risk(self, sample_transaction):
        from ml.risk_scorer import RiskScorer
        scorer = RiskScorer()
        assessment = scorer.assess(sample_transaction, ml_fraud_score=0.1)
        assert assessment.risk_tier in ("LOW", "MEDIUM")
        assert assessment.composite_score < 0.5
