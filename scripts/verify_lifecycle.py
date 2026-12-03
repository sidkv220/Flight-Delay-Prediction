"""Run real HTTP API/MLflow integration against disposable SQLite databases.

Requires requirements-integration.txt in this interpreter and a separate API
interpreter with model_service/requirements.txt. No Teams messages are sent:
a local HTTP receiver validates actual notification payloads instead.
Airflow task bodies run directly with in-memory Variables/context; this does
not test the deployed scheduler, XCom service, PostgreSQL, Grafana or Docker.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

ROOT = Path(__file__).resolve().parents[1]
READY_TIMEOUT_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 5


def free_port() -> int:
    """Reserve an available loopback port long enough to choose it."""
    with socket.socket() as connection:
        connection.bind(("127.0.0.1", 0))
        return connection.getsockname()[1]


def http_json(url: str, *, post: bool = False):
    """Return status/body, including HTTP error bodies for failure assertions."""
    request = urllib.request.Request(url, data=b"{}" if post else None)
    try:
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as reply:
            return reply.status, json.load(reply)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def wait_ready(url: str, process: subprocess.Popen) -> None:
    """Wait for a real health endpoint, failing early if its process exits."""
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Service exited before readiness: {url}")
        try:
            with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT_SECONDS) as reply:
                if reply.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.2)
    raise TimeoutError(f"Readiness timed out: {url}")


def stop(process: subprocess.Popen) -> None:
    """Stop a disposable service and its worker processes as one process group."""
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGTERM)
        else:
            process.terminate()
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
        process.wait()


def make_fixture(folder: Path) -> None:
    """Create reproducible synthetic data and a trusted startup model."""
    import joblib
    import numpy as np
    import pandas as pd

    sys.path.insert(0, str(ROOT / "airflow/dags"))
    from utils.training import FEATURES, TARGET, build_frame, build_pipeline

    rng = np.random.default_rng(12)
    count = 2000
    hour = rng.integers(5, 23, count)
    raw = pd.DataFrame(
        {
            "AIRLINE": rng.choice(["AA", "DL", "UA"], count),
            "ORIGIN_AIRPORT": rng.choice(["JFK", "ATL", "ORD"], count),
            "DESTINATION_AIRPORT": rng.choice(["LAX", "SFO", "DEN"], count),
            "SCHEDULED_DEPARTURE": hour * 100 + 15,
            "DAY_OF_WEEK": rng.integers(1, 8, count),
            "DISTANCE": np.arange(count) + 500,
            "DEPARTURE_DELAY": np.where(hour > 14, 30, 0),
        }
    )
    training = folder / "data/training"
    training.mkdir(parents=True)
    raw.iloc[:1000].to_csv(training / "base_train.csv", index=False)
    raw.iloc[1000:1400].to_csv(training / "test_set.csv", index=False)
    raw.iloc[1400:].to_csv(folder / "stream.csv", index=False)
    frame = build_frame(raw.iloc[:1000])
    pipeline = build_pipeline().fit(frame[FEATURES], frame[TARGET])
    joblib.dump(pipeline, folder / "model.pkl")


def run_check(api_python: Path, folder: Path, logs: Path) -> dict:
    """Start both services, run lifecycle tasks and verify failed-reload preservation."""
    logs.mkdir(parents=True, exist_ok=True)
    make_fixture(folder)
    api_url = f"http://127.0.0.1:{free_port()}"
    tracking_url = f"http://127.0.0.1:{free_port()}"
    messages = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            messages.append(json.loads(self.rfile.read(length)))
            self.send_response(202)
            self.end_headers()

        def log_message(self, *_args):
            return

    sink = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
    Thread(target=sink.serve_forever, daemon=True).start()
    env = os.environ.copy()
    env.update(
        DATABASE_URL=f"sqlite:///{folder / 'api.db'}",
        MODEL_PATH=str(folder / "model.pkl"),
        MLFLOW_TRACKING_URI=tracking_url,
        MLFLOW_MODEL_NAME="LifecycleCheck",
        DATA_DIR=str(folder / "data"),
        API_URL=api_url,
        TEAMS_ML_WEBHOOK=f"http://127.0.0.1:{sink.server_port}/ml",
        MLFLOW_HTTP_REQUEST_MAX_RETRIES="0",
        MLFLOW_HTTP_REQUEST_TIMEOUT="2",
        TRAIN_MIN_NEW_ROWS="200",
        TRAIN_REQUIRE_DRIFT="false",
        AIRFLOW_HOME=str(folder / "airflow"),
        GX_ANALYTICS_ENABLED="false",
    )
    with ExitStack() as stack:
        stack.callback(sink.server_close)
        stack.callback(sink.shutdown)
        tracking_log = stack.enter_context((logs / "mlflow.log").open("w"))
        mlflow = subprocess.Popen(
            [
                str(api_python),
                "-m",
                "mlflow",
                "server",
                "--host",
                "127.0.0.1",
                "--port",
                tracking_url.rsplit(":", 1)[1],
                "--workers",
                "1",
                "--backend-store-uri",
                f"sqlite:///{folder / 'registry.db'}",
                "--serve-artifacts",
                "--artifacts-destination",
                str(folder / "artifacts"),
            ],
            cwd=folder,
            env=env,
            stdout=tracking_log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        stack.callback(stop, mlflow)
        wait_ready(f"{tracking_url}/health", mlflow)
        api_log = stack.enter_context((logs / "api.log").open("w"))
        api = subprocess.Popen(
            [
                str(api_python),
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                api_url.rsplit(":", 1)[1],
            ],
            cwd=ROOT / "model_service",
            env=env,
            stdout=api_log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        stack.callback(stop, api)
        wait_ready(f"{api_url}/health", api)
        worker_log = stack.enter_context((logs / "tasks.log").open("w"))
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "tests/integration/lifecycle_worker.py"),
                str(folder),
            ],
            cwd=ROOT,
            env=env,
            check=True,
            timeout=240,
            stdout=worker_log,
            stderr=subprocess.STDOUT,
        )
        result = json.loads((folder / "result.json").read_text())
        if len(messages) != 2:
            raise AssertionError(f"Expected promotion and rejection notifications: {messages}")
        before = http_json(f"{api_url}/health")[1]
        stop(mlflow)
        status, _ = http_json(f"{api_url}/reload-model", post=True)
        after = http_json(f"{api_url}/health")[1]
        if status != 503 or before != after:
            raise AssertionError("Failed registry reload changed the served model")
        result.update(failed_reload_preserves_model=True, local_webhook_receipts=len(messages))
        return result


def main() -> None:
    """Keep logs outside the temporary databases for reproducible diagnostics."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-python", type=Path, required=True)
    parser.add_argument("--logs", type=Path, default=Path("integration-results"))
    args = parser.parse_args()
    with TemporaryDirectory(prefix="flight-lifecycle-") as directory:
        result = run_check(args.api_python.absolute(), Path(directory), args.logs.resolve())
    (args.logs / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
