#!/usr/bin/env bash
# Deploy the Citi Transaction Pipeline to AWS.
# Usage: ./scripts/deploy.sh [dev|staging|prod]
set -euo pipefail

ENVIRONMENT="${1:-dev}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
TIMESTAMP=$(date +%Y%m%d%H%M%S)

# ── Config ────────────────────────────────────────────────────────────────────
RAW_BUCKET="citi-txn-raw-${ENVIRONMENT}"
PROCESSED_BUCKET="citi-txn-processed-${ENVIRONMENT}"
GLUE_SCRIPTS_BUCKET="citi-txn-glue-scripts-${ENVIRONMENT}"
AWS_REGION="${AWS_REGION:-us-east-1}"
STACK_PREFIX="citi-txn"

echo "=== Deploying Citi Transaction Pipeline (env: ${ENVIRONMENT}) ==="

# ── Step 1: Upload Glue job script to S3 ─────────────────────────────────────
echo "[1/5] Uploading Glue job script..."
aws s3 cp \
  "${ROOT_DIR}/glue/glue_job.py" \
  "s3://${GLUE_SCRIPTS_BUCKET}/glue-scripts/citi-txn-etl-job.py" \
  --region "${AWS_REGION}"

# ── Step 2: Deploy Kinesis stack ──────────────────────────────────────────────
echo "[2/5] Deploying Kinesis CloudFormation stack..."
aws cloudformation deploy \
  --template-file "${ROOT_DIR}/infrastructure/cloudformation/kinesis.yaml" \
  --stack-name "${STACK_PREFIX}-kinesis-${ENVIRONMENT}" \
  --parameter-overrides "Environment=${ENVIRONMENT}" \
  --capabilities CAPABILITY_IAM \
  --region "${AWS_REGION}" \
  --no-fail-on-empty-changeset

# ── Step 3: Deploy Glue stack ─────────────────────────────────────────────────
echo "[3/5] Deploying Glue CloudFormation stack..."
aws cloudformation deploy \
  --template-file "${ROOT_DIR}/infrastructure/cloudformation/glue.yaml" \
  --stack-name "${STACK_PREFIX}-glue-${ENVIRONMENT}" \
  --parameter-overrides \
    "Environment=${ENVIRONMENT}" \
    "RawBucket=${RAW_BUCKET}" \
    "ProcessedBucket=${PROCESSED_BUCKET}" \
    "GlueScriptsBucket=${GLUE_SCRIPTS_BUCKET}" \
  --capabilities CAPABILITY_NAMED_IAM \
  --region "${AWS_REGION}" \
  --no-fail-on-empty-changeset

# ── Step 4: Deploy Redshift stack ─────────────────────────────────────────────
if [[ "${ENVIRONMENT}" != "dev" ]]; then
  echo "[4/5] Deploying Redshift CloudFormation stack..."
  aws cloudformation deploy \
    --template-file "${ROOT_DIR}/infrastructure/cloudformation/redshift.yaml" \
    --stack-name "${STACK_PREFIX}-redshift-${ENVIRONMENT}" \
    --parameter-overrides \
      "Environment=${ENVIRONMENT}" \
      "ProcessedBucket=${PROCESSED_BUCKET}" \
    --capabilities CAPABILITY_NAMED_IAM \
    --region "${AWS_REGION}" \
    --no-fail-on-empty-changeset
else
  echo "[4/5] Skipping Redshift deployment in dev environment."
fi

# ── Step 5: Run database migrations ──────────────────────────────────────────
echo "[5/5] Applying Redshift DDL..."
python "${ROOT_DIR}/scripts/setup_infra.py" --env "${ENVIRONMENT}"

echo "=== Deployment complete ==="
