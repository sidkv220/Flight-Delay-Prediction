"""Smoke-test real MLflow registration, champion aliases and reload in a temporary registry.

Run in the API container or an environment with model_service/requirements.txt:
    python scripts/verify_registry.py
This uses a temporary SQLite registry and local artifacts. It never contacts Teams.
It does not substitute for a full Compose/DAG acceptance run.
"""

import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

import mlflow
import mlflow.sklearn
from mlflow import MlflowClient

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "airflow/dags"), str(ROOT / "model_service")]
from app.model_loader import ModelLoader  # noqa: E402
from utils.training import FEATURES, TARGET, build_frame, build_pipeline  # noqa: E402


def verify_registry(directory: Path) -> None:
    """Publish two versions, reload them, and preserve serving state after failed reload."""
    tracking_uri = f"sqlite:///{directory / 'registry.db'}"
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.create_experiment(
        "registry-smoke", artifact_location=(directory / "artifacts").as_uri()
    )
    mlflow.set_experiment("registry-smoke")
    name = "FlightDelaySmoke"
    os.environ.update(MLFLOW_TRACKING_URI=tracking_uri, MLFLOW_MODEL_NAME=name)
    frame = build_frame(pd.read_csv(ROOT / "data/training/base_train.csv").head(500))
    model = build_pipeline().set_params(classifier__n_estimators=5)
    model.fit(frame[FEATURES], frame[TARGET])
    client = MlflowClient()
    loader = ModelLoader()
    for expected in ("1", "2"):
        with mlflow.start_run():
            mlflow.sklearn.log_model(
                model,
                artifact_path="model",
                registered_model_name=name,
                pip_requirements=["scikit-learn==1.6.1", "pandas==2.2.3", "numpy==1.26.4"],
            )
        client.set_registered_model_alias(name, "champion", expected)
        loader.reload_model()
        pipeline, version, source = loader.snapshot()
        assert version == f"{name}:v{expected}@champion" and source == "mlflow"
        assert pipeline.predict_proba(frame[FEATURES].head(2)).shape == (2, 2)
    previous = loader.snapshot()
    os.environ["MLFLOW_MODEL_ALIAS"] = "does-not-exist"
    try:
        loader.reload_model()
    except mlflow.MlflowException:
        assert loader.snapshot() == previous
    else:
        raise AssertionError("Missing alias unexpectedly reloaded")
    print("PASS: registration, v1/v2 champion reload and failed-reload preservation")


def main() -> None:
    """Run without leaving registry files behind or changing the process environment."""
    previous = os.environ.copy()
    try:
        with TemporaryDirectory() as directory:
            verify_registry(Path(directory))
    finally:
        os.environ.clear()
        os.environ.update(previous)


if __name__ == "__main__":
    main()
