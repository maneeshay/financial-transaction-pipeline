"""Offline model training pipeline for fraud detection.

Trains an XGBoost classifier on historical labeled transaction data,
evaluates it, and registers the best model in MLflow.

Run: python -m ml.model_trainer --data s3://citi-txn-processed/labeled/ --run-name v1.0
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import mlflow
import mlflow.xgboost
import numpy as np
import pandas as pd
import xgboost as xgb
from imblearn.over_sampling import SMOTE
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    confusion_matrix,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold, cross_val_score

from config.settings import get_settings
from ml.feature_engineering import FEATURE_NAMES, engineer_features_batch
from utils.logger import get_logger

log = get_logger(__name__)


class FraudModelTrainer:
    """Trains, evaluates, and registers the fraud detection XGBoost model."""

    # Hyperparameters tuned via Optuna; frozen here for reproducibility
    BEST_PARAMS = {
        "n_estimators": 500,
        "max_depth": 7,
        "learning_rate": 0.05,
        "subsample": 0.8,
        "colsample_bytree": 0.8,
        "min_child_weight": 3,
        "gamma": 0.1,
        "reg_alpha": 0.1,
        "reg_lambda": 1.0,
        # Class weight to handle ~1% fraud prevalence
        "scale_pos_weight": 50,
        "eval_metric": "aucpr",
        "use_label_encoder": False,
        "tree_method": "hist",
        "random_state": 42,
    }

    def __init__(self) -> None:
        cfg = get_settings()
        mlflow.set_tracking_uri(cfg.mlflow_tracking_uri)
        mlflow.set_experiment(cfg.mlflow_experiment_name)
        self._cfg = cfg

    def train(self, data_path: str, run_name: str) -> str:
        """Train model, log to MLflow, return run_id."""
        log.info("loading_training_data", path=data_path)
        df = self._load_data(data_path)

        X, y = self._prepare_features(df)
        log.info("class_distribution", fraud=int(y.sum()), total=len(y))

        # SMOTE to balance the heavily skewed dataset
        sm = SMOTE(random_state=42, k_neighbors=5)
        X_resampled, y_resampled = sm.fit_resample(X, y)

        with mlflow.start_run(run_name=run_name) as run:
            mlflow.log_params(self.BEST_PARAMS)
            mlflow.log_param("smote", True)
            mlflow.log_param("training_samples", len(X_resampled))

            model = xgb.XGBClassifier(**self.BEST_PARAMS)
            model.fit(
                X_resampled,
                y_resampled,
                eval_set=[(X, y)],
                verbose=False,
            )

            metrics = self._evaluate(model, X, y)
            mlflow.log_metrics(metrics)
            log.info("training_metrics", **metrics)

            # Feature importance
            importance = dict(zip(FEATURE_NAMES, model.feature_importances_))
            mlflow.log_dict(importance, "feature_importance.json")

            # Register model
            mlflow.xgboost.log_model(
                model,
                artifact_path="fraud_model",
                registered_model_name=self._cfg.fraud_model_name,
            )
            run_id = run.info.run_id

        log.info("training_complete", run_id=run_id, **metrics)
        return run_id

    def _load_data(self, path: str) -> pd.DataFrame:
        if path.startswith("s3"):
            import awswrangler as wr
            return wr.s3.read_parquet(path, dataset=True)
        return pd.read_parquet(path)

    def _prepare_features(self, df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        feature_df = engineer_features_batch(df)
        y = df["is_fraud"].astype(int).values
        return feature_df.values.astype(np.float32), y

    def _evaluate(self, model: xgb.XGBClassifier, X: np.ndarray, y: np.ndarray) -> dict:
        y_prob = model.predict_proba(X)[:, 1]
        y_pred = (y_prob >= self._cfg.fraud_threshold).astype(int)
        return {
            "roc_auc": float(roc_auc_score(y, y_prob)),
            "avg_precision": float(average_precision_score(y, y_prob)),
            "precision": float(
                classification_report(y, y_pred, output_dict=True)["1"]["precision"]
            ),
            "recall": float(
                classification_report(y, y_pred, output_dict=True)["1"]["recall"]
            ),
            "f1": float(
                classification_report(y, y_pred, output_dict=True)["1"]["f1-score"]
            ),
        }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True)
    parser.add_argument("--run-name", default="fraud-model-training")
    args = parser.parse_args()

    trainer = FraudModelTrainer()
    run_id = trainer.train(args.data, args.run_name)
    print(f"MLflow run_id: {run_id}")


if __name__ == "__main__":
    main()
