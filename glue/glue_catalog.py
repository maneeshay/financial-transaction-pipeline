"""Glue Data Catalog management — create databases, tables, and partitions."""
from __future__ import annotations

from dataclasses import dataclass

import boto3

from config.settings import get_settings
from utils.logger import get_logger

log = get_logger(__name__)


@dataclass
class GlueTable:
    database: str
    table_name: str
    s3_location: str
    columns: list[dict]  # [{"Name": "...", "Type": "..."}]
    partition_keys: list[dict] = None  # type: ignore[assignment]
    format: str = "parquet"
    compression: str = "SNAPPY"


class GlueCatalogManager:
    def __init__(self) -> None:
        cfg = get_settings()
        self._client = boto3.client("glue", region_name=cfg.aws_region)
        self._cfg = cfg

    def ensure_database(self, db_name: str | None = None) -> None:
        name = db_name or self._cfg.glue_database_name
        try:
            self._client.create_database(
                DatabaseInput={
                    "Name": name,
                    "Description": "Citi financial transaction pipeline database",
                }
            )
            log.info("glue_database_created", database=name)
        except self._client.exceptions.AlreadyExistsException:
            log.debug("glue_database_exists", database=name)

    def create_or_update_table(self, table: GlueTable) -> None:
        input_def = self._build_table_input(table)
        try:
            self._client.create_table(
                DatabaseName=table.database, TableInput=input_def
            )
            log.info("glue_table_created", table=table.table_name)
        except self._client.exceptions.AlreadyExistsException:
            self._client.update_table(
                DatabaseName=table.database, TableInput=input_def
            )
            log.info("glue_table_updated", table=table.table_name)

    def add_partition(
        self,
        database: str,
        table_name: str,
        partition_values: list[str],
        s3_location: str,
    ) -> None:
        try:
            self._client.create_partition(
                DatabaseName=database,
                TableName=table_name,
                PartitionInput={
                    "Values": partition_values,
                    "StorageDescriptor": {
                        "Location": s3_location,
                        "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                        "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                        "SerdeInfo": {
                            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                        },
                    },
                },
            )
        except self._client.exceptions.AlreadyExistsException:
            log.debug("partition_exists", values=partition_values)

    def run_crawler(self, crawler_name: str) -> None:
        try:
            self._client.start_crawler(Name=crawler_name)
            log.info("crawler_started", crawler=crawler_name)
        except self._client.exceptions.CrawlerRunningException:
            log.warning("crawler_already_running", crawler=crawler_name)

    def _build_table_input(self, table: GlueTable) -> dict:
        fmt_map = {
            "parquet": {
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    "Parameters": {"serialization.format": "1"},
                },
            },
            "json": {
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe",
                },
            },
        }
        fmt = fmt_map.get(table.format, fmt_map["parquet"])
        return {
            "Name": table.table_name,
            "StorageDescriptor": {
                "Columns": table.columns,
                "Location": table.s3_location,
                **fmt,
                "Compressed": table.compression != "NONE",
            },
            "PartitionKeys": table.partition_keys or [],
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": table.format,
                "compressionType": table.compression.lower(),
            },
        }
