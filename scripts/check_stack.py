"""Check that the running stack works, from your own computer (no extra package needed).

Run it from the project folder while `docker compose up` is running:

    python scripts/check_stack.py              # health of every service (about 10 s)
    python scripts/check_stack.py --demo       # + the 5 demo files through the pipelines (~5 min)
    python scripts/check_stack.py --training   # + one training_dag run (needs >= 200 new rows)

Every check prints PASS, WARN (works but something to look at) or FAIL with the reason.
The demo needs the files made by: python scripts/make_demo_files.py <clean csv> data/demo_files
"""

import argparse
import base64
import json
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API = "http://localhost:8000"
AIRFLOW = "http://localhost:8080"
GRAFANA = "http://localhost:3000"
WEBAPP = "http://localhost:8501"
MLFLOW = "http://localhost:5000"
DATA_DOCS = "http://localhost:8085"
EXPECTED_DAGS = {"ingestion_dag", "prediction_dag", "training_dag"}
EXPECTED_TABLES = {
    "predictions",
    "prediction_batches",
    "ingestion_stats",
    "training_stats",
    "training_runs",
}
DEMO_EXPECTATIONS = {  # file -> (criticality, valid rows, invalid rows)
    "demo_1_all_errors.csv": ("high", 0, 10),
    "demo_2_clean.csv": ("none", 10, 0),
    "demo_3_clean.csv": ("none", 10, 0),
    "demo_4_clean.csv": ("none", 10, 0),
    "demo_5_mixed.csv": ("medium", 6, 4),
}
SAMPLE_FLIGHT = {
    "airline": "AA",
    "origin_airport": "JFK",
    "destination_airport": "LAX",
    "departure_hour": 8,
    "day_of_week": 3,
    "distance": 2475,
}

failures = 0
warnings = 0


# Small helpers
def report(ok: bool | None, message: str) -> None:
    """Print one result line: ok=True PASS, ok=None WARN, ok=False FAIL."""
    global failures, warnings
    label = {True: "PASS", None: "WARN", False: "FAIL"}[ok]
    failures += ok is False
    warnings += ok is None
    print(f"[{label}] {message}")


def http(method: str, url: str, body=None, headers=None, timeout=30, retries=2):
    """Return (status code, parsed JSON or text), retrying transient disconnects."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    last_error = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                status, raw = response.status, response.read().decode()
            break
        except urllib.error.HTTPError as error:
            status, raw = error.code, error.read().decode()
            break
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            last_error = error
            if attempt < retries:
                time.sleep(1 + attempt)
            else:
                return 0, str(last_error)
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, raw


def read_env() -> dict:
    """Values of the .env file (the same credentials as the containers)."""
    env = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip()
    return env


def sql(env: dict, query: str) -> list[list[str]]:
    """Run a query in the db container; rows of '|'-separated values."""
    command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "db",
        "psql",
        "-U",
        env.get("POSTGRES_USER", "dsp"),
        "-d",
        env.get("POSTGRES_DB", "dsp"),
        "-tA",
        "-c",
        query,
    ]
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=60)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    return [line.split("|") for line in result.stdout.strip().splitlines() if line]


def basic_auth(user: str, password: str) -> dict:
    """HTTP Basic authentication header for Grafana."""
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {"Authorization": f"Basic {token}"}


# Airflow REST API (Airflow 3: JWT token from /auth/token)
class Airflow:
    """Minimal client of the Airflow 3 REST API (JWT login, trigger, task states)."""

    def __init__(self, env: dict):
        """Log in once and keep the access token."""
        status, body = http(
            "POST",
            f"{AIRFLOW}/auth/token",
            {
                "username": env.get("AIRFLOW_ADMIN_USERNAME", "admin"),
                "password": env.get("AIRFLOW_ADMIN_PASSWORD", "admin"),
            },
        )
        if status not in (200, 201) or "access_token" not in body:
            raise RuntimeError(f"Airflow login failed ({status}): {body}")
        self.headers = {"Authorization": f"Bearer {body['access_token']}"}

    def get(self, path: str):
        """GET an Airflow API path and return (status, JSON body)."""
        # DAG-run state reads can exceed the ordinary health-check timeout while
        # Airflow is scheduling GX-heavy ingestion tasks.
        timeout = 120 if "/dagRuns/" in path else 30
        code, body = http("GET", f"{AIRFLOW}/api/v2{path}", headers=self.headers, timeout=timeout)
        if code != 200 or not isinstance(body, dict):
            raise RuntimeError(f"Airflow GET {path} failed ({code}): {body}")
        return body

    def trigger(self, dag_id: str) -> str:
        """Trigger a DAG run now and return its run id."""
        status, body = http(
            "POST",
            f"{AIRFLOW}/api/v2/dags/{dag_id}/dagRuns",
            {"logical_date": None},
            headers=self.headers,
        )
        if status not in (200, 201):
            raise RuntimeError(f"cannot trigger {dag_id} ({status}): {body}")
        return body["dag_run_id"]

    def wait(self, dag_id: str, run_id: str, timeout: int = 600) -> str:
        """Wait for a DAG run to finish; return its state."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            state = self.get(f"/dags/{dag_id}/dagRuns/{run_id}").get("state")
            if state in ("success", "failed"):
                return state
            time.sleep(5)
        return "timeout"

    def task_states(self, dag_id: str, run_id: str) -> dict:
        """Map task_id -> state for one DAG run."""
        instances = self.get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances")["task_instances"]
        return {ti["task_id"]: ti["state"] for ti in instances}


# Checks
def check_api() -> None:
    """Health, a single prediction and the history endpoint of the model API."""
    status, body = http("GET", f"{API}/health")
    report(status == 200 and body.get("model_loaded"), f"API /health -> {status} {body}")

    status, body = http("POST", f"{API}/predict", {"features": [SAMPLE_FLIGHT]})
    ok = status == 200 and body["predictions"][0]["prediction"] in ("Delayed", "On Time")
    detail = body["predictions"][0] if ok else body
    report(ok, f"API /predict one flight -> {status} {detail}")

    status, _ = http("POST", f"{API}/predict", {"features": [dict(SAMPLE_FLIGHT, day_of_week=9)]})
    report(status == 422, f"API rejects day_of_week=9 -> {status} (expected 422)")

    status, body = http("GET", f"{API}/past-predictions?source=webapp&limit=5")
    report(
        status == 200 and len(body) >= 1,
        f"API /past-predictions -> {status}, {len(body) if status == 200 else body} row(s)",
    )


def check_services(env: dict) -> Airflow | None:
    """Health of MLflow, Airflow, the webapp and nginx; return an Airflow client if possible."""
    status, body = http("GET", f"{WEBAPP}/_stcore/health")
    report(status == 200, f"Webapp {WEBAPP} -> {status} {body}")

    status, body = http("GET", f"{MLFLOW}/health")
    report(status == 200, f"MLflow {MLFLOW}/health -> {status} {body}")

    status, body = http("GET", f"{AIRFLOW}/api/v2/monitor/health")
    states = (
        [body.get(part, {}).get("status") for part in ("metadatabase", "scheduler")]
        if status == 200
        else [body]
    )
    report(
        states == ["healthy", "healthy"], f"Airflow health (metadatabase, scheduler) -> {states}"
    )

    airflow = None
    try:
        airflow = Airflow(env)
        dags = {dag["dag_id"]: dag["is_paused"] for dag in airflow.get("/dags")["dags"]}
        report(set(dags) >= EXPECTED_DAGS, f"Airflow DAGs loaded: {sorted(dags)}")
        report(not any(dags.get(d) for d in EXPECTED_DAGS), "Airflow DAGs are not paused")
        errors = airflow.get("/importErrors")["import_errors"]
        report(not errors, f"Airflow DAG import errors: {len(errors)}")
    except RuntimeError as error:
        report(False, str(error))

    status, _ = http("GET", f"{DATA_DOCS}/")
    hint = "" if status == 200 else " (normal before the first ingestion)"
    report(True if status == 200 else None, f"nginx Data Docs {DATA_DOCS} -> {status}{hint}")
    return airflow


def check_grafana(env: dict) -> None:
    """Dashboards, alert rules and Teams contact points provisioned in Grafana."""
    auth = basic_auth(
        env.get("GRAFANA_ADMIN_USER", "admin"), env.get("GRAFANA_ADMIN_PASSWORD", "admin")
    )
    check_grafana_dashboards(auth)
    check_grafana_alert_rules(auth)
    check_grafana_contact_points(auth)


def check_grafana_dashboards(auth: dict) -> None:
    """Both provisioned dashboards exist."""
    status, body = http("GET", f"{GRAFANA}/api/search?type=dash-db", headers=auth)
    titles = sorted(dashboard["title"] for dashboard in body) if status == 200 else body
    report(status == 200 and len(titles) >= 2, f"Grafana dashboards: {titles}")


def check_grafana_alert_rules(auth: dict) -> None:
    """At least 4 alert rules are loaded and none of them is in error."""
    status, body = http("GET", f"{GRAFANA}/api/prometheus/grafana/api/v1/rules", headers=auth)
    groups = body["data"]["groups"] if status == 200 else []
    rules = [rule for group in groups for rule in group["rules"]]
    unhealthy = [rule["name"] for rule in rules if rule.get("health") != "ok"]
    report(
        len(rules) >= 4 and not unhealthy,
        f"Grafana alert rules: {len(rules)} loaded, unhealthy: {unhealthy or 'none'}",
    )


def check_grafana_contact_points(auth: dict) -> None:
    """Two Teams contact points; WARN while the webhook URLs are still placeholders."""
    status, body = http("GET", f"{GRAFANA}/api/v1/provisioning/contact-points", headers=auth)
    contacts = body if status == 200 else []
    teams = [contact for contact in contacts if contact.get("type") == "teams"]
    names = [contact["name"] for contact in teams]
    not_configured = [
        contact["name"]
        for contact in teams
        if "example.invalid" in contact["settings"].get("url", "")  # compose placeholder
    ]
    if len(teams) != 2:
        report(False, f"Grafana Teams contact points: {names} (expected 2)")
    elif not_configured:
        report(False, f"Grafana Teams contact points {names}: webhook URL not set in .env")
    else:
        report(True, f"Grafana Teams contact points: {names}")


def check_database(env: dict) -> None:
    """Check the 4 tables and the Airflow / MLflow databases exist (psql in the db container)."""
    try:
        tables = {
            row[0] for row in sql(env, "SELECT tablename FROM pg_tables WHERE schemaname='public'")
        }
        databases = {row[0] for row in sql(env, "SELECT datname FROM pg_database")}
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        report(False, f"database not reachable through docker compose: {error}")
        return
    report(tables >= EXPECTED_TABLES, f"PostgreSQL tables: {sorted(tables & EXPECTED_TABLES)}")
    expected_dbs = {env.get("AIRFLOW_DB", "airflow"), env.get("MLFLOW_DB", "mlflow")}
    report(expected_dbs <= databases, f"PostgreSQL databases: {sorted(databases)}")


def scheduled_prediction_count(env: dict) -> int:
    """Return the number of predictions made by the scheduled job so far."""
    return int(sql(env, "SELECT COUNT(*) FROM predictions WHERE source='scheduled'")[0][0])


def ingest_demo_files(airflow: Airflow, demo_dir: Path, raw_dir: Path) -> None:
    """Copy the demo files into raw_data and run ingestion_dag until all are consumed."""
    for name in DEMO_EXPECTATIONS:
        shutil.copy(demo_dir / name, raw_dir / name)
    for _ in DEMO_EXPECTATIONS:
        airflow.wait("ingestion_dag", airflow.trigger("ingestion_dag"))
    deadline = time.time() + 300  # the scheduled runs may also pick some of the files
    while time.time() < deadline and any((raw_dir / n).exists() for n in DEMO_EXPECTATIONS):
        time.sleep(5)


def verify_demo_results(env: dict) -> None:
    """Compare the ingestion statistics of each demo file with the expected result."""
    names = "','".join(DEMO_EXPECTATIONS)
    rows = sql(
        env,
        "SELECT DISTINCT ON (substring(file_name from 18)) substring(file_name from 18),"
        " criticality, valid_rows, invalid_rows,"
        f" report_url FROM ingestion_stats WHERE substring(file_name from 18) IN ('{names}')"
        " ORDER BY substring(file_name from 18), id DESC",
    )
    found = {row[0]: row for row in rows}
    for name, (level, valid, invalid) in DEMO_EXPECTATIONS.items():
        row = found.get(name)
        ok = row is not None and row[1:4] == [level, str(valid), str(invalid)]
        got = f"{row[1]}, {row[2]} valid / {row[3]} invalid" if row else "not ingested"
        report(ok, f"{name}: expected {level}, {valid} valid / {invalid} invalid -> got {got}")
    if found:
        url = next(iter(found.values()))[4]
        status, _ = http("GET", url)
        report(status == 200, f"Data Docs page of a run opens -> {status} {url}")


def run_demo(env: dict, airflow: Airflow) -> None:
    """Send the 5 demo files through ingestion, then check the scheduled predictions."""
    demo_dir, raw_dir = ROOT / "data" / "demo_files", ROOT / "data" / "raw_data"
    if not all((demo_dir / name).exists() for name in DEMO_EXPECTATIONS):
        report(False, f"demo files missing in {demo_dir}: run scripts/make_demo_files.py first")
        return
    predictions_before = scheduled_prediction_count(env)

    print("... copying the 5 demo files into data/raw_data and running ingestion_dag 5 times")
    ingest_demo_files(airflow, demo_dir, raw_dir)
    verify_demo_results(env)

    print("... running prediction_dag")
    state = airflow.wait("prediction_dag", airflow.trigger("prediction_dag"))
    new = scheduled_prediction_count(env) - predictions_before
    report(
        state == "success" and new > 0,
        f"prediction_dag {state}: {new} new scheduled predictions (scheduled runs count too)",
    )
    print("    Check Teams 'Data Quality Alerts': 1 HIGH (demo_1) + 1 MEDIUM (demo_5) message.")


def run_training(env: dict, airflow: Airflow) -> None:
    """Trigger training_dag, wait for it and print the promotion decision."""
    print("... running training_dag (1-3 minutes)")
    run_id = airflow.trigger("training_dag")
    state = airflow.wait("training_dag", run_id)
    tasks = airflow.task_states("training_dag", run_id)
    if tasks.get("load_data") == "skipped":
        report(
            False,
            "Requested training test skipped: fewer than TRAIN_MIN_NEW_ROWS new rows in good_data "
            "(normal; ingest more files and try again)",
        )
        return
    last = sql(
        env,
        "SELECT candidate_version, champion_version, promoted, reason "
        "FROM training_runs WHERE training_run_id = '" + run_id.replace("'", "''") + "' "
        "ORDER BY id DESC LIMIT 1",
    )
    report(state == "success" and bool(last), f"training_dag {state}: tasks {tasks}")
    if last:
        candidate, champion, promoted, reason = last[0]
        print(
            f"    candidate v{candidate} vs champion v{champion or '-'}: "
            f"{'PROMOTED' if promoted == 't' else 'REJECTED'} ({reason})"
        )
    status, body = http("GET", f"{API}/health")
    report(
        status == 200, f"API now serves {body.get('model_version')} ({body.get('model_source')})"
    )


def main() -> int:
    """Run the selected checks and return the process exit code (0 = all passed)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--demo", action="store_true", help="run the 5 demo files")
    parser.add_argument("--training", action="store_true", help="run training_dag once")
    args = parser.parse_args()

    env = read_env()
    if not env:
        report(None, ".env not found: using the default credentials")
    print("== API ==")
    check_api()
    print("== Services ==")
    airflow = check_services(env)
    print("== Grafana ==")
    check_grafana(env)
    print("== Database ==")
    check_database(env)
    if args.demo and airflow:
        print("== Demo files through the pipelines ==")
        run_demo(env, airflow)
    if args.training and airflow:
        print("== Training ==")
        run_training(env, airflow)
    if failures:
        print(f"\n{failures} CHECK(S) FAILED")
    elif warnings:
        print(f"\nCHECKS PASSED WITH {warnings} WARNING(S); review before sign-off")
    else:
        print("\nALL CHECKS PASSED")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
