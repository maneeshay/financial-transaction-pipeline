"""Risk scoring layer — combines fraud probability with rule-based signals.

Produces a composite risk_score ∈ [0, 1] and a risk_tier label.
Rules are loaded from config and can be updated without retraining the model.
"""
from __future__ import annotations

from dataclasses import dataclass

from ingestion.schema import TransactionRecord
from utils.logger import get_logger

log = get_logger(__name__)

# Rule weights — must sum to 1.0
_WEIGHT_ML_SCORE = 0.60
_WEIGHT_RULE_SCORE = 0.40

# High-risk merchant categories
_HIGH_RISK_MCC = {"6011", "6010", "7995", "9222", "9311", "5912"}
# Countries on OFAC watchlist (illustrative subset)
_RESTRICTED_COUNTRIES = {"IR", "KP", "CU", "SY", "SD"}
# Maximum acceptable USD amount for a single transaction before automatic escalation
_SINGLE_TXN_ALERT_USD = 50_000.0


@dataclass
class RiskAssessment:
    transaction_id: str
    ml_score: float
    rule_score: float
    composite_score: float
    risk_tier: str
    triggered_rules: list[str]


class RiskScorer:
    """Combines ML fraud probability with deterministic compliance rules."""

    def assess(self, txn: TransactionRecord, ml_fraud_score: float) -> RiskAssessment:
        rule_score, triggered = self._evaluate_rules(txn)
        composite = (
            _WEIGHT_ML_SCORE * ml_fraud_score + _WEIGHT_RULE_SCORE * rule_score
        )
        composite = min(max(composite, 0.0), 1.0)
        tier = self._tier(composite)

        if triggered:
            log.info(
                "rules_triggered",
                transaction_id=txn.transaction_id,
                rules=triggered,
                composite=composite,
            )

        return RiskAssessment(
            transaction_id=txn.transaction_id,
            ml_score=ml_fraud_score,
            rule_score=rule_score,
            composite_score=composite,
            risk_tier=tier,
            triggered_rules=triggered,
        )

    def _evaluate_rules(self, txn: TransactionRecord) -> tuple[float, list[str]]:
        score = 0.0
        triggered: list[str] = []

        # Rule 1: Restricted country
        if txn.merchant.country in _RESTRICTED_COUNTRIES:
            score += 0.9
            triggered.append("RESTRICTED_COUNTRY")

        # Rule 2: High-risk MCC
        if txn.merchant.mcc_code in _HIGH_RISK_MCC:
            score += 0.3
            triggered.append("HIGH_RISK_MCC")

        # Rule 3: Very large single transaction
        usd_amt = float(txn.usd_amount or txn.amount)
        if usd_amt >= _SINGLE_TXN_ALERT_USD:
            score += 0.4
            triggered.append("LARGE_TRANSACTION")

        # Rule 4: Cash advance or ATM withdrawal combined with high amount
        if txn.transaction_type.value in ("CASH_ADVANCE", "ATM_WITHDRAWAL") and usd_amt > 2_000:
            score += 0.25
            triggered.append("HIGH_CASH_ADVANCE")

        # Rule 5: Velocity — too many transactions in a short window
        count_1h = getattr(txn, "txn_count_1h", None)
        if count_1h is not None and count_1h > 10:
            score += 0.35
            triggered.append("HIGH_VELOCITY")

        # Cap at 1.0
        return min(score, 1.0), triggered

    @staticmethod
    def _tier(score: float) -> str:
        if score >= 0.85:
            return "CRITICAL"
        if score >= 0.75:
            return "HIGH"
        if score >= 0.50:
            return "MEDIUM"
        return "LOW"
