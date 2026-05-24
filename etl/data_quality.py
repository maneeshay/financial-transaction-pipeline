"""Great Expectations-style data quality checks implemented directly in PySpark.

Each check returns a QualityReport so the pipeline can decide whether to
quarantine rows, halt, or just emit a metric and continue.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utils.logger import get_logger
from utils.metrics import MetricsClient

log = get_logger(__name__)
metrics = MetricsClient()


@dataclass
class QualityCheck:
    name: str
    description: str
    check_fn: Callable[[DataFrame], int]  # returns number of failing rows


@dataclass
class QualityReport:
    total_rows: int
    checks: list[dict] = field(default_factory=list)
    passed: bool = True

    def add(self, name: str, failing: int, total: int) -> None:
        pct = failing / total * 100 if total else 0
        self.checks.append(
            {"check": name, "failing_rows": failing, "failure_pct": round(pct, 4)}
        )
        if failing > 0:
            self.passed = False
            log.warning("dq_check_failed", check=name, failing=failing, pct=pct)
            metrics.put_metric(f"DQ_{name}_Failures", failing)


class DataQualityValidator:
    """Run a suite of checks and partition the DataFrame into good/bad rows."""

    REQUIRED_NON_NULL = [
        "transaction_id",
        "account_id",
        "card_token",
        "transaction_type",
        "amount",
        "currency",
        "transaction_ts",
        "merchant_id",
        "merchant_country",
    ]

    def validate(self, df: DataFrame) -> tuple[DataFrame, DataFrame, QualityReport]:
        """
        Returns (clean_df, quarantine_df, report).
        Quarantined rows are written to S3 for manual review.
        """
        report = QualityReport(total_rows=df.count())

        # Build a boolean `_bad` flag column accumulating all violations
        bad_cond = F.lit(False)

        # ── Null checks ───────────────────────────────────────────────────────
        for col in self.REQUIRED_NON_NULL:
            null_count = df.filter(F.col(col).isNull()).count()
            report.add(f"null_{col}", null_count, report.total_rows)
            bad_cond = bad_cond | F.col(col).isNull()

        # ── Amount range ──────────────────────────────────────────────────────
        neg_amt = df.filter(F.col("amount") <= 0).count()
        report.add("non_positive_amount", neg_amt, report.total_rows)
        bad_cond = bad_cond | (F.col("amount") <= 0)

        # ── Currency format ───────────────────────────────────────────────────
        bad_currency = df.filter(
            ~F.col("currency").rlike("^[A-Z]{3}$")
        ).count()
        report.add("invalid_currency", bad_currency, report.total_rows)
        bad_cond = bad_cond | ~F.col("currency").rlike("^[A-Z]{3}$")

        # ── Future-dated transactions ─────────────────────────────────────────
        future_txns = df.filter(F.col("transaction_ts") > F.current_timestamp()).count()
        report.add("future_dated", future_txns, report.total_rows)
        bad_cond = bad_cond | (F.col("transaction_ts") > F.current_timestamp())

        # ── Duplicate transaction IDs ─────────────────────────────────────────
        dup_count = (
            report.total_rows
            - df.select("transaction_id").distinct().count()
        )
        report.add("duplicate_transaction_id", dup_count, report.total_rows)

        df_flagged = df.withColumn("_bad", bad_cond)
        clean_df = df_flagged.filter(~F.col("_bad")).drop("_bad")
        quarantine_df = df_flagged.filter(F.col("_bad")).drop("_bad")

        log.info(
            "dq_complete",
            total=report.total_rows,
            clean=clean_df.count(),
            quarantined=quarantine_df.count(),
            passed=report.passed,
        )
        return clean_df, quarantine_df, report
