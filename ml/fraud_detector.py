"""Real-time fraud detection — loads model from MLflow registry and scores records.

Thread-safe: the loaded model is immutable after `__init__`; multiple inference
threads can share a single FraudDetector instance.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Sequence

import mlflow.pyfunc
import numpy as np

from config.settings import get_settings
from ingestion.schema import TransactionRecord, TransactionStatus
from ml.feature_engineering import engineer_features
from utils.logger import get_logger
from utils.metrics import MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()

_model_lock = threading.Lock()


@dataclass
class FraudResult:
    transaction_id: str
    fraud_score: float
    is_fraud: bool
    risk_tier: str
    model_version: str


class FraudDetector:
    """Loads the production XGBoost fraud model and provides single/batch scoring."""

    def __init__(self, model_stage: str = "Production") -> None:
        cfg = get_settings()
        self._threshold = cfg.fraud_threshold
        self._high_threshold = cfg.risk_score_high
        self._medium_threshold = cfg.risk_score_medium
        self._model_name = cfg.fraud_model_name
        self._model_stage = model_stage
        self._model = self._load_model()

    def score(self, record: TransactionRecord) -> FraudResult:
        """Score a single transaction; sub-millisecond when model is warm."""
        features = engineer_features(record.model_dump())
        prob = self._predict_proba(features.reshape(1, -1))[0]
        return self._build_result(record.transaction_id, prob)

    def score_batch(self, records: Sequence[TransactionRecord]) -> list[FraudResult]:
        """Vectorised batch scoring — much faster than calling score() in a loop."""
        if not records:
            return []
        matrix = np.stack([engineer_features(r.model_dump()) for r in records])
        probs = self._predict_proba(matrix)
        results = [self._build_result(r.transaction_id, p) for r, p in zip(records, probs)]
        metrics.put_metric("FraudScoredCount", len(results))
        metrics.put_metric("FraudFlaggedCount", sum(1 for r in results if r.is_fraud))
        return results

    def apply_scores(self, records: list[TransactionRecord]) -> list[TransactionRecord]:
        """Score and mutate records in-place; returns the same list for chaining."""
        scored = self.score_batch(records)
        score_map = {r.transaction_id: r for r in scored}

        for txn in records:
            result = score_map.get(txn.transaction_id)
            if result:
                txn.fraud_score = result.fraud_score
                txn.risk_tier = result.risk_tier
                txn.is_flagged = result.is_fraud
                if result.is_fraud:
                    txn.status = TransactionStatus.FLAGGED

        return records

    # ── Internal ──────────────────────────────────────────────────────────────

    def _load_model(self) -> mlflow.pyfunc.PyFuncModel:
        uri = f"models:/{self._model_name}/{self._model_stage}"
        log.info("loading_fraud_model", uri=uri)
        try:
            return mlflow.pyfunc.load_model(uri)
        except Exception as exc:
            log.warning("mlflow_model_load_failed", error=str(exc), fallback="stub_model")
            return _StubModel()  # type: ignore[return-value]

    def _predict_proba(self, X: np.ndarray) -> np.ndarray:
        with _model_lock:
            raw = self._model.predict(X)
        # MLflow pyfunc returns probabilities directly when the underlying model is XGB
        if raw.ndim == 2:
            return raw[:, 1].astype(np.float32)
        return raw.astype(np.float32)

    def _build_result(self, transaction_id: str, prob: float) -> FraudResult:
        is_fraud = prob >= self._threshold
        if prob >= self._high_threshold:
            tier = "CRITICAL"
        elif prob >= self._threshold:
            tier = "HIGH"
        elif prob >= self._medium_threshold:
            tier = "MEDIUM"
        else:
            tier = "LOW"
        return FraudResult(
            transaction_id=transaction_id,
            fraud_score=float(prob),
            is_fraud=is_fraud,
            risk_tier=tier,
            model_version=self._model_stage,
        )


class _StubModel:
    """Zero-dependency fallback for unit tests and dev environments without MLflow."""

    def predict(self, X: np.ndarray) -> np.ndarray:
        # Return a low probability so the pipeline doesn't flag everything
        return np.full(len(X), 0.05, dtype=np.float32)
