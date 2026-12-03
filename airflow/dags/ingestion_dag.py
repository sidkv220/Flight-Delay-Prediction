"""Ingestion DAG — every minute, ingest ONE file and check its quality.

    read_data -> validate_data -> [save_statistics, send_alerts, split_and_save_data]

read_data            pick ONE random CSV in data/raw_data/, read it, delete it,
                     return its content and path (XCom)
validate_data        Great Expectations checkpoint (suite + validation definition +
                     Data Docs) and criticality: high / medium / low / none
save_statistics      summary statistics -> ingestion_stats table (PostgresHook,
                     Airflow Connection ``dsp_app_db``)
send_alerts          Teams "Data Quality Alerts" for medium / high criticality,
                     with a clickable link to this run's Data Docs page
split_and_save_data  no problem -> good_data · all rows bad -> bad_data ·
                     mixed -> one file in each folder

The three last tasks run in parallel.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

from utils.alerts import report_url, send_data_quality_alert
from utils.data_io import read_csv_as_text, split_rows, write_csv
from utils.validation import validate_file

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
RAW_DIR = DATA_DIR / "raw_data"
GOOD_DIR = DATA_DIR / "good_data"
BAD_DIR = DATA_DIR / "bad_data"
REPORTS_DIR = os.getenv("REPORTS_DIR", "/opt/airflow/reports")
APP_DB_CONN_ID = "dsp_app_db"

INSERT_STATISTICS_SQL = """
    INSERT INTO ingestion_stats (
        file_name, total_rows, valid_rows, invalid_rows, invalid_pct, criticality,
        completeness_errors, validity_errors, consistency_errors, schema_errors,
        type_errors, error_breakdown, report_url)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (file_name) DO NOTHING
"""


@task(retries=0)
def read_data() -> dict:
    """Read one random raw file and delete it so it is never ingested twice."""
    files = sorted(RAW_DIR.glob("*.csv"))
    if not files:
        raise AirflowSkipException("No file in raw_data/")
    path = random.choice(files)
    content = path.read_text(encoding="utf-8")
    path.unlink()
    print(f"Read and removed {path}")
    fingerprint = hashlib.sha256(path.name.encode() + content.encode()).hexdigest()[:16]
    return {"file_name": f"{fingerprint}_{path.name}", "file_path": str(path), "content": content}


@task
def validate_data(file: dict) -> dict:
    """Validate the file with Great Expectations and add the Data Docs URL."""
    result = validate_file(read_csv_as_text(file["content"]), REPORTS_DIR, file["file_name"])
    result["report_url"] = report_url(result.get("report_path"))
    print(
        f"{file['file_name']}: {result['invalid_rows']}/{result['total_rows']} invalid rows, "
        f"criticality={result['criticality']}, errors={result['error_breakdown']}"
    )
    print(f"Data Docs: {result['report_url']}")
    return result


@task
def save_statistics(file: dict, validation: dict) -> None:
    """Store the summary statistics (never the raw rows) for the Grafana dashboard."""
    counts = validation["category_counts"]
    PostgresHook(postgres_conn_id=APP_DB_CONN_ID).run(
        INSERT_STATISTICS_SQL,
        parameters=(
            file["file_name"],
            validation["total_rows"],
            validation["valid_rows"],
            validation["invalid_rows"],
            validation["invalid_pct"],
            validation["criticality"],
            counts["completeness"],
            counts["validity"],
            counts["consistency"],
            counts["schema"],
            counts["type"],
            json.dumps(validation["error_breakdown"]),
            validation.get("report_url"),
        ),
    )
    print(f"Saved statistics of {file['file_name']}")


@task
def send_alerts(file: dict, validation: dict) -> None:
    """Teams notification, only for medium and high criticality."""
    delivered = send_data_quality_alert(file["file_name"], validation)
    if validation["criticality"] in ("medium", "high") and not delivered:
        raise RuntimeError("Data quality notification was not delivered; check the webhook")


@task
def split_and_save_data(file: dict, validation: dict) -> None:
    """Write valid rows to good_data/ and invalid rows to bad_data/ (one or two files)."""
    good_rows, bad_rows = split_rows(read_csv_as_text(file["content"]), validation)
    for rows, folder in ((good_rows, GOOD_DIR), (bad_rows, BAD_DIR)):
        if rows.empty:
            continue
        path = write_csv(rows, folder, file["file_name"], replace_existing=True)
        print(f"Saved {len(rows)} row(s) to {path}")


@dag(
    dag_id="ingestion_dag",
    description="Ingest one raw file per minute and validate it with Great Expectations",
    schedule="* * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dsp_team", "retries": 1, "retry_delay": timedelta(seconds=20)},
    tags=["ingestion", "data-quality"],
)
def ingestion_dag():
    """Wire the tasks: read -> validate -> (statistics, alerts, split) in parallel."""
    file = read_data()
    validation = validate_data(file)
    [
        save_statistics(file, validation),
        send_alerts(file, validation),
        split_and_save_data(file, validation),
    ]


ingestion_dag()
