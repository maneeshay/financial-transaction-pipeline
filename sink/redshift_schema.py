"""DDL statements for the Redshift transaction data warehouse.

Execute via scripts/setup_infra.py or apply with Flyway/Liquibase in CI.
Tables use DISTKEY on account_id (most joins are per-account) and
SORTKEY on transaction_ts (almost all WHERE clauses filter by time).
"""

CREATE_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS finance;
"""

CREATE_TRANSACTIONS_TABLE = """
CREATE TABLE IF NOT EXISTS finance.transactions (
    transaction_id   VARCHAR(36)     NOT NULL ENCODE ZSTD,
    account_id       VARCHAR(36)     NOT NULL ENCODE ZSTD,
    card_token       VARCHAR(64)     NOT NULL ENCODE ZSTD,
    transaction_type VARCHAR(32)     NOT NULL ENCODE BYTEDICT,
    card_network     VARCHAR(16)     NOT NULL ENCODE BYTEDICT,
    status           VARCHAR(16)     NOT NULL ENCODE BYTEDICT,

    amount           NUMERIC(18, 4)  NOT NULL,
    currency         CHAR(3)         NOT NULL ENCODE BYTEDICT,
    usd_amount       NUMERIC(18, 4),

    transaction_ts   TIMESTAMP       NOT NULL,
    processing_ts    TIMESTAMP,
    ingestion_ts     TIMESTAMP,
    processed_ts     TIMESTAMP,

    merchant_id      VARCHAR(64)     ENCODE ZSTD,
    merchant_name    VARCHAR(256)    ENCODE ZSTD,
    mcc_code         CHAR(4)         ENCODE BYTEDICT,
    merchant_city    VARCHAR(128)    ENCODE ZSTD,
    merchant_country CHAR(3)         ENCODE BYTEDICT,
    merchant_postal_code VARCHAR(16) ENCODE ZSTD,

    device_id        VARCHAR(128)    ENCODE ZSTD,
    ip_address       VARCHAR(45)     ENCODE ZSTD,
    latitude         FLOAT4,
    longitude        FLOAT4,

    fraud_score      FLOAT4,
    risk_tier        VARCHAR(16)     ENCODE BYTEDICT,
    is_flagged       BOOLEAN         NOT NULL DEFAULT FALSE,
    is_high_value    BOOLEAN,
    amount_tier      VARCHAR(8)      ENCODE BYTEDICT,

    txn_count_1h     INTEGER,
    txn_amount_sum_1h NUMERIC(18, 4),
    txn_count_24h    INTEGER,
    txn_amount_sum_24h NUMERIC(18, 4),
    distinct_merchants_24h INTEGER,
    distinct_countries_24h INTEGER,

    txn_year         SMALLINT,
    txn_month        SMALLINT,
    txn_day          SMALLINT,
    txn_hour         SMALLINT,

    source_system    VARCHAR(32)     ENCODE BYTEDICT,
    pipeline_version VARCHAR(16)     ENCODE BYTEDICT
)
DISTSTYLE KEY
DISTKEY (account_id)
COMPOUND SORTKEY (transaction_ts, account_id);
"""

CREATE_FRAUD_ALERTS_TABLE = """
CREATE TABLE IF NOT EXISTS finance.fraud_alerts (
    alert_id         VARCHAR(36)     NOT NULL DEFAULT md5(random()::text),
    transaction_id   VARCHAR(36)     NOT NULL ENCODE ZSTD,
    account_id       VARCHAR(36)     NOT NULL ENCODE ZSTD,
    ml_score         FLOAT4          NOT NULL,
    rule_score       FLOAT4          NOT NULL,
    composite_score  FLOAT4          NOT NULL,
    risk_tier        VARCHAR(16)     NOT NULL ENCODE BYTEDICT,
    triggered_rules  VARCHAR(512)    ENCODE ZSTD,
    alert_ts         TIMESTAMP       NOT NULL,
    resolved         BOOLEAN         DEFAULT FALSE,
    resolved_by      VARCHAR(128)    ENCODE ZSTD,
    resolved_ts      TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (account_id)
SORTKEY (alert_ts);
"""

CREATE_ACCOUNT_RISK_SUMMARY = """
CREATE TABLE IF NOT EXISTS finance.account_risk_summary (
    account_id                VARCHAR(36)     NOT NULL ENCODE ZSTD,
    as_of_ts                  TIMESTAMP       NOT NULL,
    avg_fraud_score_7d        FLOAT4,
    max_fraud_score_7d        FLOAT4,
    flagged_txn_count_7d      INTEGER,
    total_txn_count_7d        INTEGER,
    total_usd_amount_7d       NUMERIC(18, 4),
    distinct_countries_7d     INTEGER,
    distinct_merchants_7d     INTEGER,
    current_risk_tier         VARCHAR(16)     ENCODE BYTEDICT,
    last_updated              TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (account_id)
SORTKEY (as_of_ts);
"""

UPSERT_TRANSACTION = """
BEGIN;

CREATE TEMP TABLE staging_transactions (LIKE finance.transactions);

COPY staging_transactions
FROM '{s3_manifest}'
IAM_ROLE '{iam_role}'
FORMAT AS PARQUET;

DELETE FROM finance.transactions
USING staging_transactions
WHERE finance.transactions.transaction_id = staging_transactions.transaction_id;

INSERT INTO finance.transactions
SELECT * FROM staging_transactions;

DROP TABLE staging_transactions;

COMMIT;
"""
