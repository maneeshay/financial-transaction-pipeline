"""Pure transformation functions — all stateless, testable without a real cluster."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def flatten_nested_columns(df: DataFrame) -> DataFrame:
    """Promote merchant_* and device_* nested structs to top-level columns."""
    return (
        df.withColumn("merchant_id", F.col("merchant.merchant_id"))
        .withColumn("merchant_name", F.col("merchant.merchant_name"))
        .withColumn("mcc_code", F.col("merchant.mcc_code"))
        .withColumn("merchant_city", F.col("merchant.city"))
        .withColumn("merchant_country", F.col("merchant.country"))
        .withColumn("merchant_postal_code", F.col("merchant.postal_code"))
        .withColumn("device_id", F.col("device.device_id"))
        .withColumn("ip_address", F.col("device.ip_address"))
        .withColumn("latitude", F.col("device.latitude"))
        .withColumn("longitude", F.col("device.longitude"))
        .drop("merchant", "device")
    )


def add_time_partitions(df: DataFrame) -> DataFrame:
    """Derive year/month/day/hour partition columns from transaction_ts."""
    return (
        df.withColumn("txn_year", F.year("transaction_ts"))
        .withColumn("txn_month", F.month("transaction_ts"))
        .withColumn("txn_day", F.dayofmonth("transaction_ts"))
        .withColumn("txn_hour", F.hour("transaction_ts"))
        .withColumn("txn_date", F.to_date("transaction_ts"))
        .withColumn(
            "is_weekend",
            F.dayofweek("transaction_ts").isin([1, 7]),
        )
    )


def add_velocity_features(df: DataFrame) -> DataFrame:
    """Rolling-window velocity features per account.

    Requires `transaction_ts` to be ordered. These features feed the fraud
    model and are also stored in Redshift for analyst queries.
    """
    window_1h = (
        Window.partitionBy("account_id")
        .orderBy(F.col("transaction_ts").cast("long"))
        .rangeBetween(-3600, 0)  # 1-hour look-back in seconds
    )
    window_24h = (
        Window.partitionBy("account_id")
        .orderBy(F.col("transaction_ts").cast("long"))
        .rangeBetween(-86400, 0)  # 24-hour look-back
    )

    return (
        df.withColumn("txn_count_1h", F.count("transaction_id").over(window_1h))
        .withColumn("txn_amount_sum_1h", F.sum("usd_amount").over(window_1h))
        .withColumn("txn_amount_avg_1h", F.avg("usd_amount").over(window_1h))
        .withColumn("txn_count_24h", F.count("transaction_id").over(window_24h))
        .withColumn("txn_amount_sum_24h", F.sum("usd_amount").over(window_24h))
        .withColumn("distinct_merchants_24h", F.approx_count_distinct("merchant_id").over(window_24h))
        .withColumn("distinct_countries_24h", F.approx_count_distinct("merchant_country").over(window_24h))
    )


def add_currency_normalisation(df: DataFrame, fx_rates_df: DataFrame) -> DataFrame:
    """Join FX rates and compute usd_amount where missing."""
    enriched = df.join(
        fx_rates_df.select("currency", "usd_rate"),
        on="currency",
        how="left",
    )
    return enriched.withColumn(
        "usd_amount",
        F.when(F.col("usd_amount").isNotNull(), F.col("usd_amount")).otherwise(
            F.round(F.col("amount").cast("double") * F.col("usd_rate"), 4)
        ),
    ).drop("usd_rate")


def mask_pii(df: DataFrame) -> DataFrame:
    """Replace sensitive columns with deterministic hashes for analytics tier."""
    return (
        df.withColumn("card_token_masked", F.sha2(F.col("card_token"), 256))
        .withColumn("ip_address_masked", F.sha2(F.col("ip_address"), 256))
        .drop("card_token", "ip_address")
    )


def tag_high_value_transactions(df: DataFrame, threshold_usd: float = 10_000.0) -> DataFrame:
    return df.withColumn(
        "is_high_value", F.col("usd_amount") >= F.lit(threshold_usd)
    )


def compute_account_risk_tier(df: DataFrame) -> DataFrame:
    """Map continuous fraud_score to categorical risk_tier."""
    return df.withColumn(
        "risk_tier",
        F.when(F.col("fraud_score") >= 0.85, "CRITICAL")
        .when(F.col("fraud_score") >= 0.75, "HIGH")
        .when(F.col("fraud_score") >= 0.50, "MEDIUM")
        .otherwise("LOW"),
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the most recently processed record per transaction_id."""
    window = Window.partitionBy("transaction_id").orderBy(F.col("ingestion_ts").desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
