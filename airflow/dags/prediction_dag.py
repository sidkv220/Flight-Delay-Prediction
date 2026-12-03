"""Prediction DAG — every 2 minutes, predict on the newly ingested good data.

    check_for_new_data -> make_predictions

check_for_new_data  list the files of data/good_data/ not predicted yet. If there is
                    none, raise AirflowSkipException: both tasks are skipped, so the
                    tasks skip; Airflow marks a run with skipped leaves as successful.
make_predictions    read those files and send ONE batch request to POST /predict
                    (source = "scheduled"), then remember them as processed.

Files are never moved or deleted here (the training DAG archives them). The names
of processed files are kept in the Airflow Variable ``prediction_processed_files``.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import requests
from utils.data_io import select_prediction_files, to_api_features

from airflow.exceptions import AirflowSkipException
from airflow.sdk import Variable, dag, task

DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
GOOD_DIR = DATA_DIR / "good_data"
API_URL = os.getenv("API_URL", "http://api:8000")
PROCESSED_VARIABLE = "prediction_processed_files"
MAX_BATCH_ROWS = 10_000


def processed_files() -> set[str]:
    """Names of the good_data files already sent to the API."""
    return set(json.loads(Variable.get(PROCESSED_VARIABLE, default="[]")))


def good_data_files() -> set[str]:
    """Names of the CSV files currently in good_data/."""
    return {path.name for path in GOOD_DIR.glob("*.csv")}


@task
def check_for_new_data() -> list[str]:
    """Return the new file names, or skip the whole run when there is none."""
    new_files = sorted(good_data_files() - processed_files())
    if not new_files:
        raise AirflowSkipException("No new file in good_data/: nothing to predict")
    selected = select_prediction_files(GOOD_DIR, new_files, MAX_BATCH_ROWS)
    print(f"Selected {len(selected)} of {len(new_files)} pending files")
    return selected


@task
def make_predictions(new_files: list[str]) -> int:
    """Send all rows of all new files to the API in ONE request."""
    paths = [GOOD_DIR / name for name in new_files]
    if any(not path.exists() for path in paths):
        raise FileNotFoundError("A pending prediction file disappeared before it was processed")
    frames = [pd.read_csv(path, dtype=str) for path in paths]
    request_id = hashlib.sha256()
    for path in paths:
        request_id.update(path.name.encode())
        request_id.update(path.read_bytes())
    features = to_api_features(pd.concat(frames, ignore_index=True)) if frames else []
    if len(features) != sum(len(frame) for frame in frames):
        raise ValueError("Validated files contain unusable rows; none were marked processed")
    if len(features) > MAX_BATCH_ROWS:
        raise ValueError("Batch exceeds API row limit; select a bounded set of files")
    if features:
        response = requests.post(
            f"{API_URL}/predict",
            timeout=120,
            json={
                "features": features,
                "source": "scheduled",
                "request_id": request_id.hexdigest(),
            },
        )
        response.raise_for_status()
        body = response.json()
        print(
            f"{body['count']} predictions from {len(new_files)} file(s), "
            f"model {body['model_version']}"
        )

    if not features:
        raise ValueError("No usable rows; input files were not marked as processed")
    # Remember the processed files; forget the ones archived since (keeps the list small).
    still_present = (processed_files() | set(new_files)) & good_data_files()
    Variable.set(PROCESSED_VARIABLE, json.dumps(sorted(still_present)))
    return len(features)


@dag(
    dag_id="prediction_dag",
    description="Scheduled batch predictions on newly ingested good data",
    schedule="*/2 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dsp_team", "retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["prediction"],
)
def prediction_dag():
    """Wire the tasks: check_for_new_data -> make_predictions."""
    make_predictions(check_for_new_data())


prediction_dag()
