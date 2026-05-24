"""Manage AWS Glue triggers — create, start, and monitor scheduled/conditional jobs."""
from __future__ import annotations

import boto3
from botocore.exceptions import ClientError

from config.settings import get_settings
from utils.logger import get_logger

log = get_logger(__name__)


class GlueTriggerManager:
    def __init__(self) -> None:
        cfg = get_settings()
        self._client = boto3.client("glue", region_name=cfg.aws_region)
        self._cfg = cfg

    def create_scheduled_trigger(
        self,
        trigger_name: str,
        job_name: str,
        schedule: str,  # cron expression e.g. "cron(0 */1 * * ? *)"
        job_arguments: dict | None = None,
    ) -> dict:
        """Create an hourly scheduled trigger for the ETL job."""
        try:
            response = self._client.create_trigger(
                Name=trigger_name,
                Type="SCHEDULED",
                Schedule=schedule,
                StartOnCreation=True,
                Actions=[
                    {
                        "JobName": job_name,
                        "Arguments": job_arguments or {},
                        "Timeout": self._cfg.glue_timeout_minutes,
                    }
                ],
                Description=f"Scheduled trigger for {job_name}",
            )
            log.info("trigger_created", trigger=trigger_name, schedule=schedule)
            return response
        except ClientError as e:
            if e.response["Error"]["Code"] == "AlreadyExistsException":
                log.warning("trigger_exists", trigger=trigger_name)
                return {}
            raise

    def create_conditional_trigger(
        self,
        trigger_name: str,
        predecessor_job: str,
        successor_job: str,
        predecessor_state: str = "SUCCEEDED",
    ) -> dict:
        """Create a trigger that fires the successor after predecessor completes."""
        try:
            response = self._client.create_trigger(
                Name=trigger_name,
                Type="CONDITIONAL",
                StartOnCreation=True,
                Predicate={
                    "Logical": "AND",
                    "Conditions": [
                        {
                            "LogicalOperator": "EQUALS",
                            "JobName": predecessor_job,
                            "State": predecessor_state,
                        }
                    ],
                },
                Actions=[{"JobName": successor_job}],
            )
            log.info(
                "conditional_trigger_created",
                trigger=trigger_name,
                predecessor=predecessor_job,
                successor=successor_job,
            )
            return response
        except ClientError as e:
            if e.response["Error"]["Code"] == "AlreadyExistsException":
                log.warning("trigger_exists", trigger=trigger_name)
                return {}
            raise

    def start_trigger(self, trigger_name: str) -> None:
        self._client.start_trigger(Name=trigger_name)
        log.info("trigger_started", trigger=trigger_name)

    def stop_trigger(self, trigger_name: str) -> None:
        self._client.stop_trigger(Name=trigger_name)
        log.info("trigger_stopped", trigger=trigger_name)

    def get_job_run_status(self, job_name: str, run_id: str) -> str:
        response = self._client.get_job_run(JobName=job_name, RunId=run_id)
        return response["JobRun"]["JobRunState"]

    def provision_pipeline_triggers(self) -> None:
        """Idempotent setup of all pipeline triggers."""
        cfg = self._cfg

        # Hourly ETL job
        self.create_scheduled_trigger(
            trigger_name="citi-txn-etl-hourly",
            job_name=cfg.glue_job_name,
            schedule="cron(5 * * * ? *)",  # 5 min past every hour
            job_arguments={
                "--source_database": cfg.glue_database_name,
                "--source_table": cfg.glue_raw_table,
                "--target_bucket": cfg.s3_processed_bucket,
                "--target_prefix": "enriched/transactions",
                "--redshift_connection": "citi-redshift-connection",
                "--redshift_table": f"{cfg.redshift_schema}.transactions",
            },
        )
