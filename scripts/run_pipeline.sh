#!/usr/bin/env bash
# Trigger a manual batch pipeline run for a specific date partition.
# Usage: ./scripts/run_pipeline.sh [date YYYY-MM-DD] [env]
set -euo pipefail

PROCESSING_DATE="${1:-$(date +%Y-%m-%d)}"
ENVIRONMENT="${2:-dev}"
AWS_REGION="${AWS_REGION:-us-east-1}"

RAW_BUCKET="citi-txn-raw-${ENVIRONMENT}"
PROCESSED_BUCKET="citi-txn-processed-${ENVIRONMENT}"

echo "=== Running pipeline for date: ${PROCESSING_DATE} (env: ${ENVIRONMENT}) ==="

if [[ "${ENVIRONMENT}" == "dev" ]]; then
  # Local Spark run for development
  echo "[LOCAL] Starting local Spark ETL..."
  python -m etl.spark_pipeline \
    --input "data/sample/" \
    --output "data/output/" \
    --mode append
else
  # Trigger AWS Glue job
  JOB_NAME="citi-txn-etl-job-${ENVIRONMENT}"
  echo "[AWS] Starting Glue job: ${JOB_NAME}"

  RUN_ID=$(aws glue start-job-run \
    --job-name "${JOB_NAME}" \
    --arguments \
      "--source_database=citi_transactions_db_${ENVIRONMENT}" \
      "--source_table=raw_transactions" \
      "--target_bucket=${PROCESSED_BUCKET}" \
      "--target_prefix=enriched/transactions" \
      "--redshift_connection=citi-redshift-connection" \
      "--redshift_table=finance.transactions" \
      "--processing_date=${PROCESSING_DATE}" \
    --region "${AWS_REGION}" \
    --query "JobRunId" \
    --output text)

  echo "Glue job run ID: ${RUN_ID}"
  echo "Monitor at: https://console.aws.amazon.com/gluestudio/home?region=${AWS_REGION}#/job/${JOB_NAME}/run/${RUN_ID}"

  # Poll for completion
  while true; do
    STATUS=$(aws glue get-job-run \
      --job-name "${JOB_NAME}" \
      --run-id "${RUN_ID}" \
      --query "JobRun.JobRunState" \
      --output text \
      --region "${AWS_REGION}")
    echo "Status: ${STATUS}"
    case "${STATUS}" in
      SUCCEEDED) echo "Job completed successfully."; break ;;
      FAILED|ERROR|TIMEOUT) echo "Job failed with status: ${STATUS}"; exit 1 ;;
      *) sleep 30 ;;
    esac
  done
fi
