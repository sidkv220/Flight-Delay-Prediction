"""Exercise unmodified DAG task bodies using real API/registry HTTP services.

Only the Airflow Variables and task context are in-memory substitutes. Serving,
MLflow artifacts, schemas, baseline writes, notifications and archive use real code.
"""

import json
import os
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import requests

from mlflow import MlflowClient

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "airflow/dags"))
import prediction_dag as prediction  # noqa: E402
import training_dag as training  # noqa: E402

from airflow.exceptions import AirflowSkipException  # noqa: E402


class Variables:
    """Deterministic replacement for the external Airflow Variable service."""

    values = {}

    @classmethod
    def get(cls, key, default="[]"):
        return cls.values.get(key, default)

    @classmethod
    def set(cls, key, value):
        cls.values[key] = value


def expect_skip(callback) -> None:
    """Check the actual task's no-new-data branch."""
    try:
        callback()
    except AirflowSkipException:
        return
    raise AssertionError("Expected AirflowSkipException")


def verify(folder: Path) -> dict:
    """Bootstrap from no champion, reject a slow candidate and drain a large backlog."""
    training.Variable = prediction.Variable = Variables
    xcom = {}
    context = {
        "run_id": "first-training",
        "ti": SimpleNamespace(
            xcom_push=lambda key, value: xcom.update({key: value}),
            xcom_pull=lambda **kwargs: xcom[kwargs["key"]],
        ),
    }
    training.get_current_context = lambda: context
    good = folder / "data/good_data"
    good.mkdir(parents=True)
    stream = pd.read_csv(folder / "stream.csv")
    client = MlflowClient(tracking_uri=os.environ["MLFLOW_TRACKING_URI"])
    if training.champion_version(client) is not None:
        raise AssertionError("The test must begin without a champion")
    expect_skip(prediction.check_for_new_data.function)
    counts = []
    for cycle in range(2):
        for index in range(30):
            start = cycle * 300 + index * 10
            stream.iloc[start : start + 10].to_csv(
                good / f"cycle_{cycle}_{index}.csv", index=False
            )
        counts.append(
            prediction.make_predictions.function(prediction.check_for_new_data.function())
        )
        context["run_id"] = f"training-{cycle}"
        info = training.load_data.function()
        candidate = training.train_model.function(info)
        training.save_training_stats.function(info, candidate)
        if cycle:
            training.MAX_INFERENCE_MS = 0  # Test configuration: guaranteed latency rejection.
        decision = training.evaluate_candidate.function(info, candidate)
        if not cycle:
            if decision != "promote_to_champion":
                raise AssertionError(decision)
            version = training.promote_to_champion.function(candidate)
            training.notify_api_reload.function(version)
            training.archive_data.function(info, version)
            if list(good.glob("*.csv")):
                raise AssertionError("Promoted training files were not archived")
        else:
            if decision != "notify_rejection":
                raise AssertionError(decision)
            training.notify_rejection.function(info, candidate)
            if training.champion_version(client) != version or len(list(good.glob("*.csv"))) != 30:
                raise AssertionError("Rejection changed champion or archived its files")
    served = requests.get(f"{os.environ['API_URL']}/health", timeout=10).json()
    if served["model_version"] != f"LifecycleCheck:v{version}@champion":
        raise AssertionError(served)
    artifact = client.get_model_version("LifecycleCheck", version).source
    if not artifact.startswith("mlflow-artifacts:"):
        raise AssertionError(f"Artifact proxy was not used: {artifact}")
    # The old project failed here with a single 10,010-row HTTP request.
    prediction.GOOD_DIR = folder / "backlog"
    prediction.GOOD_DIR.mkdir()
    for index in range(1001):
        stream.head(10).to_csv(prediction.GOOD_DIR / f"backlog_{index:04d}.csv", index=False)
    backlog_counts = []
    for _ in range(2):
        selected = prediction.check_for_new_data.function()
        backlog_counts.append(prediction.make_predictions.function(selected))
    if backlog_counts != [10_000, 10]:
        raise AssertionError(backlog_counts)
    expect_skip(prediction.check_for_new_data.function)
    with sqlite3.connect(folder / "api.db") as database:
        count = database.execute("SELECT count(*) FROM predictions").fetchone()[0]
        rows = database.execute(
            "SELECT champion_version, promoted FROM training_runs ORDER BY id"
        ).fetchall()
    if count != 10_610 or rows != [(None, 1), (version, 0)]:
        raise AssertionError((count, rows))
    return {
        "first_champion_created_without_workaround": True,
        "real_version_payload_accepted": True,
        "prediction_cycle_counts": counts,
        "backlog_counts": backlog_counts,
        "total_predictions": count,
        "artifact_proxy": artifact.split(":", 1)[0],
        "rejection_retains_champion_and_files": True,
        "limits": "SQLite; direct task bodies with in-memory Airflow context; local webhook",
    }


if __name__ == "__main__":
    workspace = Path(sys.argv[1])
    (workspace / "result.json").write_text(json.dumps(verify(workspace), indent=2) + "\n")
