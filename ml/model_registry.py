"""MLflow model registry helpers — promote, compare, and rollback model versions."""
from __future__ import annotations

from dataclasses import dataclass

import mlflow
from mlflow.tracking import MlflowClient

from config.settings import get_settings
from utils.logger import get_logger

log = get_logger(__name__)


@dataclass
class ModelVersion:
    name: str
    version: str
    stage: str
    run_id: str
    roc_auc: float | None
    avg_precision: float | None


class ModelRegistry:
    def __init__(self) -> None:
        cfg = get_settings()
        mlflow.set_tracking_uri(cfg.mlflow_tracking_uri)
        self._client = MlflowClient()
        self._model_name = cfg.fraud_model_name

    def promote(self, run_id: str, stage: str = "Staging") -> ModelVersion:
        """Register a run as a new model version and move it to `stage`."""
        model_uri = f"runs:/{run_id}/fraud_model"
        mv = mlflow.register_model(model_uri, self._model_name)

        self._client.transition_model_version_stage(
            name=self._model_name,
            version=mv.version,
            stage=stage,
            archive_existing_versions=(stage == "Production"),
        )
        log.info("model_promoted", version=mv.version, stage=stage, run_id=run_id)
        return self._get_version(mv.version)

    def promote_to_production(self, version: str) -> ModelVersion:
        """Promote a Staging version to Production, archiving the current one."""
        self._client.transition_model_version_stage(
            name=self._model_name,
            version=version,
            stage="Production",
            archive_existing_versions=True,
        )
        log.info("model_promoted_to_production", version=version)
        return self._get_version(version)

    def rollback(self) -> ModelVersion:
        """Restore the most recent Archived version to Production."""
        archived = self._client.search_model_versions(
            f"name='{self._model_name}' and stage='Archived'"
        )
        if not archived:
            raise RuntimeError("No archived versions available for rollback")

        latest_archived = sorted(archived, key=lambda v: int(v.version), reverse=True)[0]
        return self.promote_to_production(latest_archived.version)

    def list_versions(self) -> list[ModelVersion]:
        versions = self._client.search_model_versions(f"name='{self._model_name}'")
        return [self._get_version(v.version) for v in versions]

    def _get_version(self, version: str) -> ModelVersion:
        mv = self._client.get_model_version(self._model_name, version)
        try:
            run = self._client.get_run(mv.run_id)
            metrics = run.data.metrics
        except Exception:
            metrics = {}
        return ModelVersion(
            name=self._model_name,
            version=mv.version,
            stage=mv.current_stage,
            run_id=mv.run_id,
            roc_auc=metrics.get("roc_auc"),
            avg_precision=metrics.get("avg_precision"),
        )
