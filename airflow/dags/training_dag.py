"""Retrain on predicted stream files and compare with a protected fixed holdout.

Promotion updates the registry alias and baseline. API reload and archive then
run in parallel. Rejected data remains available for the next candidate, but
only additional stream rows count toward the next training attempt's gate.
"""

from __future__ import annotations

import json
import os
import re
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import requests
from utils.alerts import send_ml_alert
from utils.training import (
    FEATURES,
    MODEL_PARAMS,
    PRIMARY_METRIC,
    TARGET,
    assemble_training_data,
    build_frame,
    build_pipeline,
    compute_feature_stats,
    decide_promotion,
    feature_keys,
    inference_time_ms,
    standardized_mean_shift,
)

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, get_current_context, task

DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
GOOD_DIR = DATA_DIR / "good_data"
ARCHIVE_DIR = DATA_DIR / "archived_data"
WORK_DIR = DATA_DIR / ".training"
TRAINING_DIR = DATA_DIR / "training"
PREDICTED_FILES_VARIABLE = "prediction_processed_files"
API_URL = os.getenv("API_URL", "http://api:8000")
APP_DB_CONN_ID = "dsp_app_db"

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "FlightDelayModel")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")
EXPERIMENT_NAME = "flight-delay-training"

MIN_NEW_ROWS = int(os.getenv("TRAIN_MIN_NEW_ROWS", "200"))
MAX_INFERENCE_MS = float(os.getenv("TRAIN_MAX_INFERENCE_MS", "200"))
REQUIRE_DRIFT = os.getenv("TRAIN_REQUIRE_DRIFT", "false").lower() == "true"
DRIFT_THRESHOLD = float(os.getenv("TRAIN_DRIFT_THRESHOLD", "0.5"))  # in baseline std units

# good_data files already used by a REJECTED attempt (the next run waits for new ones)
SEEN_FILES_VARIABLE = "training_seen_files"

SERVING_DRIFT_SQL = """
    SELECT b.feature_name, b.mean, b.std,
           CASE b.feature_name WHEN 'DISTANCE' THEN s.distance
                               WHEN 'departure_hour' THEN s.departure_hour
                               WHEN 'DAY_OF_WEEK' THEN s.day_of_week END
    FROM training_stats b
    CROSS JOIN (SELECT AVG(distance) AS distance, AVG(departure_hour) AS departure_hour,
                       AVG(day_of_week) AS day_of_week, COUNT(*) AS n
                FROM (SELECT * FROM predictions
                      WHERE model_version = (
                          SELECT model_name || ':v' || model_version || '@champion'
                          FROM training_stats WHERE is_baseline LIMIT 1
                      )
                      AND created_at > now() - interval '30 minutes'
                      ORDER BY created_at DESC LIMIT 500) recent) s
    WHERE b.is_baseline AND b.kind = 'numerical' AND s.n >= 20
"""


# Helpers
def current_run_id() -> str:
    """Airflow run id of the running DAG run (used to tag statistics and runs)."""
    return get_current_context()["run_id"]


def read_folder(folder: Path, names: list[str] | None = None) -> pd.DataFrame:
    """Concatenate the CSV files of a folder (all of them, or only ``names``)."""
    paths = (
        [folder / name for name in names] if names is not None else sorted(folder.glob("*.csv"))
    )
    frames = [pd.read_csv(path, dtype=str) for path in paths if path.exists()]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def run_work_dir() -> Path:
    """Folder holding the train / test parquet files of the current run."""
    path = WORK_DIR / re.sub(r"[^A-Za-z0-9_.-]", "_", current_run_id())
    path.mkdir(parents=True, exist_ok=True)
    return path


def load_split(data: dict, name: str) -> pd.DataFrame:
    """Read the ``train`` or ``test`` parquet file prepared by load_data."""
    return pd.read_parquet(Path(data["folder"]) / f"{name}.parquet")


def mlflow_client():
    """Return the configured ``mlflow`` module and an ``MlflowClient``."""
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    return mlflow, MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)


def champion_version(client) -> str | None:
    """Resolve aliases from the registered model; propagate genuine registry outages."""
    from mlflow.exceptions import MlflowException

    try:
        registered = client.get_registered_model(MODEL_NAME)
    except MlflowException as exc:
        if exc.error_code == "RESOURCE_DOES_NOT_EXIST":
            return None
        raise
    version = registered.aliases.get(MODEL_ALIAS)
    return str(version) if version is not None else None


def serving_drift() -> tuple[bool, str]:
    """Bonus: compare recent serving means with the baseline (numerical features)."""
    rows = PostgresHook(postgres_conn_id=APP_DB_CONN_ID).get_records(SERVING_DRIFT_SQL)
    scores = {
        name: standardized_mean_shift(float(serving), float(mean), float(std or 0))
        for name, mean, std, serving in rows
        if serving is not None
    }
    if not scores:
        return False, "no baseline or no predictions yet"
    feature, score = max(scores.items(), key=lambda item: item[1])
    detail = f"largest shift: {feature} = {score:.2f} std (threshold {DRIFT_THRESHOLD})"
    return score >= DRIFT_THRESHOLD, detail


def post_to_api(path: str, payload: dict | None = None, timeout: int = 30) -> dict:
    """POST JSON to the model API, raise on an HTTP error, return the JSON answer."""
    response = requests.post(f"{API_URL}{path}", json=payload, timeout=timeout)
    response.raise_for_status()
    return response.json()


# Tasks
def ensure_training_is_worth_it(new: pd.DataFrame) -> None:
    """Skip the whole run unless there is enough new, two-class data (and drift if required)."""
    if len(new) < MIN_NEW_ROWS:
        raise AirflowSkipException(f"Only {len(new)} new rows (need {MIN_NEW_ROWS}): no training")
    if REQUIRE_DRIFT:
        drifted, detail = serving_drift()
        print(f"Drift check: {detail}")
        if not drifted:
            raise AirflowSkipException(f"Enough data but no significant drift ({detail})")


def training_history(seen_files: list[str]) -> pd.DataFrame:
    """Previous training data: archived_data + good_data files of a rejected attempt."""
    base = pd.read_csv(TRAINING_DIR / "base_train.csv", dtype=str)
    history_raw = pd.concat(
        [base, read_folder(ARCHIVE_DIR), read_folder(GOOD_DIR, seen_files)], ignore_index=True
    )
    return build_frame(history_raw) if not history_raw.empty else pd.DataFrame()


@task
def load_data() -> dict:
    """Decide whether to train, then build the train set and the unseen test set."""
    seen = set(json.loads(Variable.get(SEEN_FILES_VARIABLE, default="[]")))
    predicted = set(json.loads(Variable.get(PREDICTED_FILES_VARIABLE, default="[]")))
    good_files = sorted(path.name for path in GOOD_DIR.glob("*.csv") if path.name in predicted)
    new_files = [name for name in good_files if name not in seen]
    new = build_frame(read_folder(GOOD_DIR, new_files)) if new_files else pd.DataFrame()
    new = new.drop_duplicates()
    history = training_history([name for name in good_files if name in seen])
    if not new.empty:
        new = new[~feature_keys(new).isin(set(feature_keys(history)))]
    print(
        f"{len(good_files)} file(s) in good_data, {len(new_files)} new, {len(new)} new usable rows"
    )
    ensure_training_is_worth_it(new)

    holdout = build_frame(pd.read_csv(TRAINING_DIR / "test_set.csv", dtype=str))
    train, test = assemble_training_data(history, new, holdout)
    if train[TARGET].nunique() < 2:
        raise AirflowSkipException("Training data needs both classes")

    folder = run_work_dir()
    train.to_parquet(folder / "train.parquet", index=False)
    test.to_parquet(folder / "test.parquet", index=False)
    print(f"train={len(train)} rows (history {len(history)}), test={len(test)} unseen rows")
    return {
        "folder": str(folder),
        "good_files": good_files,
        "train_rows": len(train),
        "test_rows": len(test),
    }


@task
def train_model(data: dict) -> dict:
    """Fit the candidate, log it to MLflow and register it as a new model version."""
    from sklearn.metrics import accuracy_score, f1_score

    mlflow, client = mlflow_client()
    mlflow.set_experiment(EXPERIMENT_NAME)
    train, test = load_split(data, "train"), load_split(data, "test")

    model = build_pipeline()
    with mlflow.start_run(run_name=f"training-{current_run_id()}") as run:
        model.fit(train[FEATURES], train[TARGET])
        predictions = model.predict(test[FEATURES])
        metrics = {
            "accuracy": float(accuracy_score(test[TARGET], predictions)),
            "f1": float(f1_score(test[TARGET], predictions, zero_division=0)),
            "inference_ms_per_100_rows": inference_time_ms(model, test[FEATURES]),
        }
        mlflow.log_params(
            {**MODEL_PARAMS, "train_rows": data["train_rows"], "test_rows": data["test_rows"]}
        )
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(
            sk_model=model,
            artifact_path="model",
            registered_model_name=MODEL_NAME,
            signature=mlflow.models.infer_signature(test[FEATURES], predictions),
            pip_requirements=["scikit-learn==1.6.1", "pandas==2.2.3", "numpy==1.26.4"],
        )
        mlflow_run_id = run.info.run_id

    version = next(
        model_version.version
        for model_version in client.search_model_versions(f"name='{MODEL_NAME}'")
        if model_version.run_id == mlflow_run_id
    )
    print(f"Candidate {MODEL_NAME} v{version}: {metrics}")
    return {"mlflow_run_id": mlflow_run_id, "version": str(version), **metrics}


@task
def save_training_stats(data: dict, candidate: dict) -> None:
    """Store the training feature statistics (they become the baseline only if promoted)."""
    features = compute_feature_stats(load_split(data, "train"))
    post_to_api(
        "/training-stats",
        {
            "training_run_id": current_run_id(),
            "model_name": MODEL_NAME,
            "model_version": candidate["version"],
            "features": features,
        },
    )
    print(f"Saved statistics of {len(features)} features (not a baseline yet)")


@task.branch
def evaluate_candidate(data: dict, candidate: dict) -> str:
    """Compare candidate and champion on the same test set; return the next task id."""
    from sklearn.metrics import accuracy_score, f1_score

    mlflow, client = mlflow_client()
    test = load_split(data, "test")
    champion = champion_version(client)
    champion_accuracy = None
    champion_score = None
    if champion is not None:
        champion_model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{champion}")
        champion_predictions = champion_model.predict(test[FEATURES])
        champion_accuracy = float(accuracy_score(test[TARGET], champion_predictions))
        champion_score = float(f1_score(test[TARGET], champion_predictions, zero_division=0))

    decision = decide_promotion(
        candidate[PRIMARY_METRIC],
        champion_score,
        candidate["inference_ms_per_100_rows"],
        MAX_INFERENCE_MS,
        metric_name=PRIMARY_METRIC,
    )
    print(f"Candidate v{candidate['version']} vs champion v{champion}: {decision}")

    # The comparison is logged on the candidate's MLflow run, promoted or not.
    with mlflow.start_run(run_id=candidate["mlflow_run_id"]):
        if champion_accuracy is not None:
            mlflow.log_metric("champion_accuracy", champion_accuracy)
            mlflow.log_metric("champion_primary_score", champion_score)
        mlflow.log_metric("promoted", int(decision.promote))
        mlflow.set_tags(
            {
                "primary_metric": PRIMARY_METRIC,
                "champion_version": str(champion),
                "decision": "promoted" if decision.promote else "rejected",
                "decision_reason": decision.reason,
            }
        )

    post_to_api(
        "/training-runs",
        {
            "training_run_id": current_run_id(),
            "candidate_version": candidate["version"],
            "champion_version": champion,
            "primary_metric": PRIMARY_METRIC,
            "candidate_score": candidate[PRIMARY_METRIC],
            "champion_score": champion_score,
            "candidate_accuracy": candidate["accuracy"],
            "champion_accuracy": champion_accuracy,
            "candidate_inference_ms": candidate["inference_ms_per_100_rows"],
            "inference_threshold_ms": MAX_INFERENCE_MS,
            "training_rows": data["train_rows"],
            "test_rows": data["test_rows"],
            "promoted": decision.promote,
            "reason": decision.reason,
        },
    )
    get_current_context()["ti"].xcom_push(
        key="decision",
        value={
            "champion_version": champion,
            "champion_accuracy": champion_accuracy,
            "reason": decision.reason,
        },
    )
    return "promote_to_champion" if decision.promote else "notify_rejection"


@task
def promote_to_champion(candidate: dict) -> str:
    """Move the @champion alias and make this run's statistics the drift baseline."""
    _, client = mlflow_client()
    client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, candidate["version"])
    post_to_api("/training-stats/baseline", {"training_run_id": current_run_id()})
    print(f"{MODEL_NAME} v{candidate['version']} is now @{MODEL_ALIAS}")
    return candidate["version"]


@task
def notify_api_reload(version: str) -> None:
    """Ask the API to load the new champion, then tell the ML Alerts channel."""
    served = post_to_api("/reload-model", timeout=120)["model_version"]
    expected = f"{MODEL_NAME}:v{version}@{MODEL_ALIAS}"
    if served != expected:
        raise RuntimeError(f"API serves {served}; expected {expected}")
    print(f"API now serves {served}")
    delivered = send_ml_alert(
        "New champion model promoted",
        {"Model": f"{MODEL_NAME} v{version}", "Served by the API": served},
    )
    if not delivered:
        raise RuntimeError("Promotion notification was not delivered")


@task
def archive_data(data: dict, version: str) -> None:
    """Move the good_data files used for this training to archived_data/."""
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    moved = 0
    for name in data["good_files"]:
        source = GOOD_DIR / name
        if not source.exists():
            continue
        target = ARCHIVE_DIR / name
        if target.exists():
            target = ARCHIVE_DIR / f"{source.stem}_v{version}.csv"
        shutil.move(str(source), str(target))
        moved += 1
    Variable.set(SEEN_FILES_VARIABLE, "[]")
    shutil.rmtree(data["folder"], ignore_errors=True)
    print(f"Archived {moved} file(s) to archived_data/")


@task
def notify_rejection(data: dict, candidate: dict) -> None:
    """Alert ML Alerts with the reason; the next run will wait for new data."""
    decision = get_current_context()["ti"].xcom_pull(task_ids="evaluate_candidate", key="decision")
    champion_accuracy = decision["champion_accuracy"]
    delivered = send_ml_alert(
        "Candidate model NOT promoted",
        {
            "Candidate": f"{MODEL_NAME} v{candidate['version']}",
            "Primary metric": PRIMARY_METRIC,
            "Candidate score": f"{candidate[PRIMARY_METRIC]:.4f}",
            "Candidate accuracy": f"{candidate['accuracy']:.4f}",
            "Champion": f"v{decision['champion_version']}",
            "Champion accuracy": f"{champion_accuracy:.4f}"
            if champion_accuracy is not None
            else "n/a",
            "Inference (100 rows)": f"{candidate['inference_ms_per_100_rows']:.1f} ms",
        },
        text=f"Reason: {decision['reason']}",
    )
    if not delivered:
        raise RuntimeError("Rejection notification was not delivered")
    Variable.set(SEEN_FILES_VARIABLE, json.dumps(data["good_files"]))
    shutil.rmtree(data["folder"], ignore_errors=True)


# DAG wiring
@dag(
    dag_id="training_dag",
    description="Retrain on new data, compare with the champion, promote in MLflow",
    schedule="0 */6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dsp_team", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["training", "mlflow"],
)
def training_dag():
    """Wire the tasks; evaluate_candidate branches to promotion or rejection."""
    data = load_data()
    candidate = train_model(data)
    decision = evaluate_candidate(data, candidate)
    save_training_stats(data, candidate) >> decision

    version = promote_to_champion(candidate)
    decision >> [version, notify_rejection(data, candidate)]
    notify_api_reload(version)
    archive_data(data, version)


training_dag()
