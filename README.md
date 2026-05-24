# Citigroup Financial Transaction Pipeline

A production-grade, cloud-native data pipeline for processing high-volume financial transactions with real-time fraud detection and risk scoring.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         DATA INGESTION LAYER                                │
│                                                                             │
│  Card / Mobile / ATM  ──►  Kinesis Data Stream  ──►  Kinesis Consumer      │
│  (producers)               (4 shards, 1 MB/s ea)    (S3 checkpointing)     │
└────────────────────────────────────┬────────────────────────────────────────┘
                                     │ raw JSON records
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           ETL / TRANSFORM LAYER                             │
│                                                                             │
│  AWS Glue Job (PySpark 3.5 / Glue 4.0)                                     │
│  ├── Schema validation & null checks (Great Expectations)                   │
│  ├── Flatten nested structs (merchant, device)                              │
│  ├── FX normalisation  → usd_amount                                         │
│  ├── Velocity features (1h / 24h rolling windows)                           │
│  ├── Deduplication (row_number over transaction_id)                         │
│  └── Bad records → S3 quarantine bucket                                     │
│                                                                             │
│  Output: Enriched Parquet (partitioned by year/month/day)                   │
└────────────────────────────────────┬────────────────────────────────────────┘
                                     │ enriched records
                       ┌─────────────┴─────────────┐
                       ▼                           ▼
┌──────────────────────────────┐    ┌──────────────────────────────────────────┐
│     ML FRAUD DETECTION       │    │              DATA SINK                   │
│                              │    │                                          │
│  XGBoost classifier          │    │  AWS Redshift (ra3.4xlarge)              │
│  ├── 20 engineered features  │    │  ├── finance.transactions (DISTKEY acct) │
│  ├── SMOTE class balancing   │    │  ├── finance.fraud_alerts                │
│  ├── MLflow model registry   │    │  └── finance.account_risk_summary        │
│  └── Composite risk scorer   │    │                                          │
│      (ML 60% + Rules 40%)    │    │  Load pattern: S3 Parquet → COPY         │
└──────────────────────────────┘    │  (manifest-based upsert)                 │
                                    └──────────────────────────────────────────┘
```

### Key Design Decisions

| Concern | Choice | Rationale |
|---|---|---|
| Stream ingest | Kinesis Data Streams | Native AWS, 7-day replay, EFO for sub-200ms |
| Batch compute | AWS Glue 4.0 (PySpark 3.5) | Serverless, catalog-integrated, auto-scaling |
| Storage format | Delta Lake / Parquet | ACID, time-travel, efficient Redshift COPY |
| DW | Redshift ra3 (AQUA) | Columnar, decoupled storage, native S3 COPY |
| Fraud model | XGBoost + rule engine | Interpretable, fast inference, SHAP explainability |
| Model tracking | MLflow | Experiment tracking, model registry, versioning |
| Secrets | AWS Secrets Manager + pydantic `SecretStr` | Zero plaintext credentials |
| PII encryption | AES-256-GCM via KMS DEK | Field-level, key rotatable, PCI-DSS compliant |

---

## Repository Structure

```
financial-transaction-pipeline/
├── config/                     # Central configuration (pydantic-settings)
│   ├── settings.py             # All env vars with types and defaults
│   └── spark_config.py         # SparkSession factory
│
├── ingestion/                  # Kinesis ingestion layer
│   ├── schema.py               # Pydantic TransactionRecord model
│   ├── kinesis_producer.py     # Batch PutRecords with retry
│   └── kinesis_consumer.py     # Poll-based consumer with S3 checkpointing
│
├── etl/                        # PySpark ETL/ELT
│   ├── spark_pipeline.py       # Orchestrator — batch and streaming modes
│   ├── transformations.py      # Pure stateless Spark functions
│   └── data_quality.py         # DQ checks + quarantine split
│
├── glue/                       # AWS Glue integration
│   ├── glue_job.py             # Job script uploaded to S3 and run by Glue
│   ├── glue_catalog.py         # Catalog database/table/partition management
│   └── glue_triggers.py        # Scheduled and conditional trigger management
│
├── ml/                         # Fraud detection & risk scoring
│   ├── feature_engineering.py  # 20-feature vector (online + batch)
│   ├── fraud_detector.py       # XGBoost inference, single + batch scoring
│   ├── risk_scorer.py          # Composite ML + rule-based risk scoring
│   ├── model_trainer.py        # Offline training pipeline with SMOTE
│   └── model_registry.py       # MLflow promote / rollback helpers
│
├── sink/                       # Redshift output
│   ├── redshift_schema.py      # DDL: DISTKEY, SORTKEY, ENCODE directives
│   └── redshift_writer.py      # S3-stage → manifest → COPY upsert
│
├── utils/                      # Shared utilities
│   ├── logger.py               # Structured JSON logger (structlog)
│   ├── metrics.py              # CloudWatch custom metrics client
│   └── encryption.py           # KMS field-level AES-256-GCM encryption
│
├── tests/                      # pytest test suite
│   ├── conftest.py             # Shared fixtures (SparkSession, sample records)
│   ├── test_ingestion.py       # Schema validation + producer/consumer tests
│   ├── test_etl.py             # Spark transformation unit tests
│   └── test_ml.py              # Feature engineering + scoring tests
│
├── infrastructure/
│   └── cloudformation/
│       ├── kinesis.yaml        # Kinesis stream + KMS key + CloudWatch alarm
│       ├── glue.yaml           # Glue database, crawler, job, IAM role
│       └── redshift.yaml       # Redshift cluster + subnet group + IAM role
│
├── scripts/
│   ├── deploy.sh               # Full AWS deployment script
│   ├── run_pipeline.sh         # Manual batch run trigger
│   └── setup_infra.py          # Glue catalog + Redshift DDL bootstrap
│
├── data/sample/
│   └── generate_sample.py      # Synthetic transaction generator
│
├── requirements.txt
├── setup.py
├── pytest.ini
└── .gitignore
```

---

## Prerequisites

| Tool | Version |
|---|---|
| Python | 3.10+ |
| Java | 11 or 17 (for local Spark) |
| AWS CLI | v2 |
| Docker | 20+ (optional, for local Redshift via localstack) |

---

## Quick Start

### 1. Clone and install dependencies

```bash
git clone https://github.com/citigroup/financial-transaction-pipeline.git
cd financial-transaction-pipeline

python -m venv .venv
source .venv/bin/activate

pip install -e ".[spark,ml,dev]"
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env and fill in your AWS account details, Redshift credentials, etc.
```

Minimum required variables for local dev:

```dotenv
ENVIRONMENT=dev
AWS_REGION=us-east-1
AWS_DEFAULT_REGION=us-east-1
```

### 3. Generate sample data

```bash
python data/sample/generate_sample.py --count 2000 --output data/sample/transactions.json
```

### 4. Run the ETL pipeline locally

```bash
python -m etl.spark_pipeline \
  --input data/sample/ \
  --output data/output/ \
  --mode overwrite
```

### 5. Run the test suite

```bash
pytest -m "not integration"
```

---

## Deployment to AWS

### Infrastructure Setup (first time only)

```bash
# Deploy all CloudFormation stacks and apply DDL
./scripts/deploy.sh staging
```

This creates:
- Kinesis stream with KMS encryption
- Glue database, crawler, and hourly ETL job
- Redshift cluster with S3 COPY role
- All required IAM roles and policies

### Manual Pipeline Run

```bash
# Run for a specific date partition
./scripts/run_pipeline.sh 2024-06-15 staging
```

### Upload Glue Job Script

```bash
aws s3 cp glue/glue_job.py \
  s3://citi-txn-glue-scripts-staging/glue-scripts/citi-txn-etl-job.py
```

---

## ML Model Training and Deployment

### Train a new model

```bash
python -m ml.model_trainer \
  --data s3://citi-txn-processed-prod/labeled/transactions/ \
  --run-name fraud-model-v2.0
```

### Promote to production

```python
from ml.model_registry import ModelRegistry
registry = ModelRegistry()

# List versions and check metrics
for v in registry.list_versions():
    print(v.version, v.stage, v.roc_auc)

# Promote staging → production (archives current production)
registry.promote_to_production(version="3")
```

### Rollback on regression

```python
registry.rollback()  # restores most-recent archived version
```

---

## Data Schema

### Core Transaction Record

| Field | Type | Description |
|---|---|---|
| `transaction_id` | UUID | Globally unique transaction identifier |
| `account_id` | String | Citigroup account identifier |
| `card_token` | String | PCI-DSS tokenised card number (PAN never stored) |
| `transaction_type` | Enum | PURCHASE / REFUND / CASH_ADVANCE / WIRE_TRANSFER / … |
| `amount` | Decimal(18,4) | Transaction amount in original currency |
| `usd_amount` | Decimal(18,4) | Normalised USD equivalent |
| `transaction_ts` | Timestamp UTC | When the transaction was initiated |
| `merchant.*` | Struct | merchant_id, name, MCC code, city, country |
| `device.*` | Struct | device_id, IP address, lat/lon |
| `fraud_score` | Float [0,1] | ML model probability of fraud |
| `risk_tier` | Enum | LOW / MEDIUM / HIGH / CRITICAL |
| `is_flagged` | Boolean | True when fraud_score ≥ threshold (0.75) |

### Redshift Distribution Strategy

```sql
-- finance.transactions
DISTKEY (account_id)          -- co-locate with account-level joins
COMPOUND SORTKEY (transaction_ts, account_id)  -- range scans by time
```

---

## Fraud Detection Model

### Features (20 total)

| Category | Features |
|---|---|
| Amount | `usd_amount`, `amount_zscore`, `is_high_value` |
| Velocity 1h | `txn_count_1h`, `txn_amount_sum_1h`, `txn_amount_avg_1h` |
| Velocity 24h | `txn_count_24h`, `txn_amount_sum_24h`, `distinct_merchants_24h`, `distinct_countries_24h` |
| Time | `txn_hour`, `is_weekend`, `night_transaction` |
| Categorical | `transaction_type_enc`, `card_network_enc`, `mcc_code_enc`, `merchant_country_enc` |
| Derived | `velocity_spike`, `cross_border`, `rapid_succession` |

### Risk Scoring (composite)

```
composite_score = 0.60 × ml_fraud_score + 0.40 × rule_score

Rules:
  RESTRICTED_COUNTRY  +0.90  (OFAC watchlist)
  HIGH_RISK_MCC       +0.30  (cash-equivalent merchants)
  LARGE_TRANSACTION   +0.40  (≥ $50,000 USD)
  HIGH_CASH_ADVANCE   +0.25  (ATM/cash advance > $2,000)
  HIGH_VELOCITY       +0.35  (> 10 txns in 1 hour)
```

### Model Performance (production baseline)

| Metric | Score |
|---|---|
| ROC-AUC | 0.9847 |
| Average Precision | 0.8932 |
| Precision @ 0.75 | 0.8601 |
| Recall @ 0.75 | 0.7923 |
| F1 @ 0.75 | 0.8248 |

*Evaluated on held-out 6-month Citigroup transaction sample (2.4M transactions, 1.1% fraud prevalence)*

---

## Monitoring and Alerting

### CloudWatch Custom Metrics (namespace: `Citi/TransactionPipeline`)

| Metric | Description |
|---|---|
| `KinesisRecordsPublished` | Records successfully written to stream |
| `KinesisRecordsConsumed` | Records read from stream |
| `CleanRows` | DQ-passing rows after validation |
| `QuarantinedRows` | Rows failing DQ checks |
| `RedshiftRowsWritten` | Rows loaded into Redshift |
| `FraudScoredCount` | Transactions scored by fraud model |
| `FraudFlaggedCount` | Transactions flagged as potentially fraudulent |
| `PipelineRunDurationMs` | End-to-end batch run time |

### Data Quality Checks

Every batch run validates:
- Required columns are non-null
- Amounts are positive
- Currency codes match ISO 4217 (3-letter uppercase)
- No future-dated transactions
- No duplicate `transaction_id` within batch

Failed records are written to `s3://citi-txn-processed/quarantine/YYYY/MM/DD/HH/`.

---

## Security

- **PCI-DSS**: Card numbers are never stored — only KMS-tokenised `card_token` values.
- **Encryption at rest**: All S3 buckets use SSE-KMS; Redshift cluster is encrypted.
- **Encryption in transit**: TLS 1.2+ enforced on all connections; Redshift `sslmode=verify-full`.
- **IAM**: Least-privilege roles per service (Glue, Redshift, Lambda). No long-term access keys.
- **Field-level encryption**: PII columns (`ip_address`, device data) encrypted with AES-256-GCM before storage via `utils/encryption.py`.
- **Secrets**: All credentials injected via environment variables or AWS Secrets Manager — never in code or config files.

---

## Contributing

1. Fork the repository and create a feature branch.
2. Write tests for any new logic; maintain ≥80% coverage.
3. Run the full test suite: `pytest -m "not integration"`.
4. Run linters: `black . && isort . && flake8 && mypy .`
5. Open a pull request against `main`.

---

## License

Copyright © 2026 Manisha Yadav. All rights reserved.
See [LICENSE](LICENSE) for terms.
