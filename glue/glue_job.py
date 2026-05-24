"""AWS Glue PySpark job — executed directly by the Glue runtime.

This script is uploaded to S3 and referenced by the Glue Job definition.
It uses GlueContext for automatic catalog integration and DynamicFrames
for schema flexibility when processing raw Kinesis/S3 landing data.

Deploy:
    aws s3 cp glue/glue_job.py s3://<bucket>/glue-scripts/citi-txn-etl-job.py
    aws glue start-job-run --job-name citi-txn-etl-job
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import DropFields, Filter, Map, ResolveChoice
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ── Glue job bootstrap ────────────────────────────────────────────────────────
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "source_database",
        "source_table",
        "target_bucket",
        "target_prefix",
        "redshift_connection",
        "redshift_table",
        "processing_date",  # YYYY-MM-DD — passed by the Glue trigger
    ],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

logger = glue_context.get_logger()
logger.info(f"Starting job {args['JOB_NAME']} for {args['processing_date']}")


# ── Step 1: Read from Glue Catalog (raw landing zone) ─────────────────────────
raw_dyf = glue_context.create_dynamic_frame.from_catalog(
    database=args["source_database"],
    table_name=args["source_table"],
    push_down_predicate=f"txn_date='{args['processing_date']}'",
    transformation_ctx="raw_dyf",
)
logger.info(f"Raw record count: {raw_dyf.count()}")


# ── Step 2: Resolve type conflicts from the dynamic schema ────────────────────
resolved_dyf = ResolveChoice.apply(
    raw_dyf,
    specs=[
        ("amount", "cast:double"),
        ("usd_amount", "cast:double"),
        ("fraud_score", "cast:double"),
        ("txn_count_1h", "cast:long"),
        ("txn_count_24h", "cast:long"),
    ],
    transformation_ctx="resolved_dyf",
)


# ── Step 3: Convert to Spark DataFrame for richer transformations ─────────────
df = resolved_dyf.toDF()

df = (
    df
    # Standardise nulls
    .fillna({"usd_amount": 0.0, "fraud_score": 0.0, "risk_tier": "LOW"})
    # Coerce timestamps
    .withColumn("transaction_ts", F.to_timestamp("transaction_ts"))
    .withColumn("ingestion_ts", F.to_timestamp("ingestion_ts"))
    .withColumn("processed_ts", F.lit(datetime.now(timezone.utc).isoformat()))
    # Partition helpers
    .withColumn("txn_year", F.year("transaction_ts"))
    .withColumn("txn_month", F.month("transaction_ts"))
    .withColumn("txn_day", F.dayofmonth("transaction_ts"))
    # Amount tier for Redshift distribution key optimisation
    .withColumn(
        "amount_tier",
        F.when(F.col("usd_amount") >= 10_000, "HIGH")
        .when(F.col("usd_amount") >= 1_000, "MEDIUM")
        .otherwise("LOW"),
    )
    # Drop raw nested structs already flattened upstream
    .drop("merchant", "device", "_corrupt_record")
    .dropDuplicates(["transaction_id"])
)

logger.info(f"Transformed record count: {df.count()}")


# ── Step 4: Write enriched Parquet to S3 (partitioned) ────────────────────────
target_path = f"s3://{args['target_bucket']}/{args['target_prefix']}"
(
    df.write
    .format("parquet")
    .mode("append")
    .partitionBy("txn_year", "txn_month", "txn_day")
    .option("compression", "snappy")
    .save(target_path)
)
logger.info(f"Wrote enriched data to {target_path}")


# ── Step 5: Write to Redshift via Glue connection ─────────────────────────────
enriched_dyf = DynamicFrame.fromDF(df, glue_context, "enriched_dyf")

glue_context.write_dynamic_frame.from_jdbc_conf(
    frame=enriched_dyf,
    catalog_connection=args["redshift_connection"],
    connection_options={
        "dbtable": args["redshift_table"],
        "database": "transactions_dw",
        "preactions": "",  # handled by UPSERT logic in sink/redshift_writer.py
    },
    redshift_tmp_dir=f"s3://{args['target_bucket']}/tmp/glue/",
    transformation_ctx="redshift_sink",
)
logger.info(f"Loaded data into Redshift table: {args['redshift_table']}")


# ── Step 6: Update Glue Catalog with new partition ────────────────────────────
glue_context.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"path": target_path},
    format="parquet",
    transformation_ctx="catalog_update_dyf",
)

job.commit()
logger.info("Job committed successfully")
