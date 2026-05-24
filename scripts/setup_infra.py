"""Bootstrap script — create Glue catalog objects and apply Redshift DDL.

Run once after a fresh deployment, or any time you add new tables.
Usage: python scripts/setup_infra.py --env dev
"""
from __future__ import annotations

import argparse
import os
import sys

# Allow running from project root without installing the package
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import get_settings
from glue.glue_catalog import GlueCatalogManager, GlueTable
from utils.logger import get_logger

log = get_logger(__name__)


def setup_glue_catalog() -> None:
    mgr = GlueCatalogManager()
    cfg = get_settings()

    mgr.ensure_database()
    log.info("glue_database_ready", db=cfg.glue_database_name)

    raw_table = GlueTable(
        database=cfg.glue_database_name,
        table_name=cfg.glue_raw_table,
        s3_location=f"s3://{cfg.s3_raw_bucket}/transactions/",
        columns=[
            {"Name": "transaction_id", "Type": "string"},
            {"Name": "account_id", "Type": "string"},
            {"Name": "card_token", "Type": "string"},
            {"Name": "transaction_type", "Type": "string"},
            {"Name": "card_network", "Type": "string"},
            {"Name": "status", "Type": "string"},
            {"Name": "amount", "Type": "double"},
            {"Name": "currency", "Type": "string"},
            {"Name": "usd_amount", "Type": "double"},
            {"Name": "transaction_ts", "Type": "timestamp"},
            {"Name": "processing_ts", "Type": "timestamp"},
            {"Name": "merchant", "Type": "struct<merchant_id:string,merchant_name:string,mcc_code:string,city:string,country:string>"},
            {"Name": "device", "Type": "struct<device_id:string,ip_address:string,latitude:double,longitude:double>"},
            {"Name": "fraud_score", "Type": "double"},
            {"Name": "risk_tier", "Type": "string"},
            {"Name": "is_flagged", "Type": "boolean"},
            {"Name": "source_system", "Type": "string"},
            {"Name": "pipeline_version", "Type": "string"},
            {"Name": "ingestion_ts", "Type": "timestamp"},
        ],
        partition_keys=[
            {"Name": "txn_year", "Type": "int"},
            {"Name": "txn_month", "Type": "int"},
            {"Name": "txn_day", "Type": "int"},
        ],
        format="json",
    )
    mgr.create_or_update_table(raw_table)
    log.info("raw_table_ready", table=cfg.glue_raw_table)


def setup_redshift_ddl() -> None:
    cfg = get_settings()
    if cfg.environment == "dev":
        log.info("skipping_redshift_ddl_in_dev")
        return
    from sink.redshift_writer import RedshiftWriter
    writer = RedshiftWriter()
    writer.apply_ddl()
    log.info("redshift_ddl_applied")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev")
    args = parser.parse_args()

    os.environ["ENVIRONMENT"] = args.env

    log.info("setup_start", env=args.env)
    setup_glue_catalog()
    setup_redshift_ddl()
    log.info("setup_complete")


if __name__ == "__main__":
    main()
