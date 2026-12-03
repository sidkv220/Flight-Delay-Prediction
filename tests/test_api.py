"""API tests with FastAPI's TestClient, a SQLite database and a small model file."""

import joblib
import numpy as np
import pandas as pd
import pytest
from app import database, main, models
from app.model_loader import model_loader
from app.schemas import FlightFeatures, PredictionRequest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OrdinalEncoder

FLIGHT = {
    "airline": "aa",
    "origin_airport": "JFK",
    "destination_airport": "LAX",
    "departure_hour": 8,
    "day_of_week": 3,
    "distance": 2475,
}


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    rng = np.random.default_rng(0)
    df = pd.DataFrame(
        {
            "AIRLINE": rng.choice(["AA", "DL"], 200),
            "ORIGIN_AIRPORT": rng.choice(["JFK", "ATL"], 200),
            "DESTINATION_AIRPORT": rng.choice(["LAX", "ORD"], 200),
            "departure_hour": rng.integers(0, 24, 200),
            "DAY_OF_WEEK": rng.integers(1, 8, 200),
            "DISTANCE": rng.integers(100, 3000, 200).astype(float),
        }
    )
    model = Pipeline(
        [
            (
                "preprocessor",
                ColumnTransformer(
                    [
                        (
                            "cat",
                            OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1),
                            ["AIRLINE", "ORIGIN_AIRPORT", "DESTINATION_AIRPORT"],
                        )
                    ],
                    remainder="passthrough",
                ),
            ),
            ("classifier", RandomForestClassifier(n_estimators=10, random_state=0)),
        ]
    ).fit(df, (df["departure_hour"] > 15).astype(int))
    model_file = tmp_path_factory.mktemp("model") / "model.pkl"
    joblib.dump(model, model_file)

    mp = pytest.MonkeyPatch()
    mp.setenv("MODEL_PATH", str(model_file))
    mp.setattr(
        model_loader,
        "_load_from_registry",
        lambda: (_ for _ in ()).throw(RuntimeError("no MLflow in tests")),
    )
    models.Base.metadata.drop_all(bind=database.engine)
    with TestClient(main.app) as test_client:  # runs the lifespan (startup)
        yield test_client
    models.Base.metadata.drop_all(bind=database.engine)
    mp.undo()


def test_health_reports_the_file_model(client):
    body = client.get("/health").json()
    assert body == {
        "status": "healthy",
        "model_loaded": True,
        "model_version": model_loader.model_version,
        "model_source": "file",
    }


def test_single_prediction_is_returned_and_saved(client):
    response = client.post("/predict", json={"features": [FLIGHT]})
    assert response.status_code == 200
    item = response.json()["predictions"][0]
    assert item["airline"] == "AA"  # normalised
    assert item["prediction"] in ("Delayed", "On Time") and 0 <= item["probability"] <= 1
    saved = client.get("/past-predictions", params={"source": "webapp"}).json()
    assert saved[0]["airline"] == "AA" and saved[0]["model_version"] == model_loader.model_version


def test_batch_prediction_from_the_scheduled_job(client):
    batch = [dict(FLIGHT, departure_hour=h) for h in range(10)]
    response = client.post("/predict", json={"features": batch, "source": "scheduled"})
    assert response.status_code == 200 and response.json()["count"] == 10
    assert len(client.get("/past-predictions", params={"source": "scheduled"}).json()) == 10


@pytest.mark.parametrize(
    "payload",
    [
        {"features": []},
        {"features": [dict(FLIGHT, departure_hour=24)]},
        {"features": [dict(FLIGHT, distance=-1)]},
        {"features": [FLIGHT], "source": "somewhere"},
    ],
)
def test_invalid_input_is_rejected_with_422(client, payload):
    assert client.post("/predict", json=payload).status_code == 422


def test_past_predictions_filters(client):
    today = pd.Timestamp.now(tz="UTC").date().isoformat()
    every = client.get("/past-predictions", params={"start_date": today, "end_date": today}).json()
    assert len(every) == 11
    assert (
        client.get(
            "/past-predictions", params={"start_date": "2000-01-01", "end_date": "2000-01-02"}
        ).json()
        == []
    )
    assert len(client.get("/past-predictions", params={"limit": 3}).json()) == 3
    bad = client.get(
        "/past-predictions", params={"start_date": "2030-01-02", "end_date": "2030-01-01"}
    )
    assert bad.status_code == 400


def test_reload_model_keeps_current_model_when_mlflow_is_down(client):
    response = client.post("/reload-model")
    assert response.status_code == 503
    assert client.get("/health").json()["model_loaded"] is True


def test_training_stats_baseline_and_runs(client):
    stats = {
        "training_run_id": "run-1",
        "model_name": "FlightDelayModel",
        "model_version": "1",
        "features": [
            {"feature_name": "DISTANCE", "kind": "numerical", "mean": 900.0, "std": 300.0},
            {
                "feature_name": "AIRLINE",
                "kind": "categorical",
                "top_value": "AA",
                "top_freq": 0.6,
                "distribution": {"AA": 0.6, "DL": 0.4},
            },
        ],
    }
    assert client.post("/training-stats", json=stats).json() == {
        "training_run_id": "run-1",
        "rows_saved": 2,
    }
    assert (
        client.post("/training-stats/baseline", json={"training_run_id": "run-1"}).json()[
            "baseline_rows"
        ]
        == 2
    )
    assert (
        client.post("/training-stats/baseline", json={"training_run_id": "nope"}).status_code
        == 404
    )

    run = {
        "training_run_id": "run-1",
        "candidate_version": "1",
        "candidate_accuracy": 0.8,
        "promoted": True,
        "reason": "first run",
    }
    assert client.post("/training-runs", json=run).status_code == 201


def test_schemas_normalise_and_validate():
    assert FlightFeatures(**FLIGHT).airline == "AA"
    with pytest.raises(ValidationError):
        FlightFeatures(**dict(FLIGHT, day_of_week=0))
    assert PredictionRequest(features=[FLIGHT]).source == "webapp"


def test_scheduled_retry_returns_committed_batch_without_duplicates(client):
    request_id = "a" * 64
    payload = {"features": [FLIGHT], "source": "scheduled", "request_id": request_id}
    before = len(client.get("/past-predictions?limit=10000").json())
    first = client.post("/predict", json=payload)
    second = client.post("/predict", json=payload)
    assert first.status_code == second.status_code == 200
    assert first.json() == second.json()
    assert len(client.get("/past-predictions?limit=10000").json()) == before + 1
    payload["features"] = [FLIGHT | {"distance": 1000}]
    assert client.post("/predict", json=payload).status_code == 409


def test_reload_during_prediction_preserves_prediction_version(client, monkeypatch):
    original, version, source = model_loader.snapshot()

    class ReloadDuringInference:
        def predict_proba(self, frame):
            model_loader._swap(original, "new-version", source)
            return original.predict_proba(frame)

    monkeypatch.setattr(model_loader, "pipeline", ReloadDuringInference())
    monkeypatch.setattr(model_loader, "model_version", version)
    response = client.post("/predict", json={"features": [FLIGHT]})
    assert response.status_code == 200
    assert response.json()["model_version"] == version


def test_unknown_airline_has_same_policy_as_ingestion(client):
    response = client.post("/predict", json={"features": [FLIGHT | {"airline": "ZZ"}]})
    assert response.status_code == 422


def test_training_run_persists_the_primary_metric(client):
    from sqlalchemy import select

    payload = {
        "training_run_id": "f1-comparison",
        "candidate_version": "2",
        "champion_version": "1",
        "primary_metric": "f1",
        "candidate_score": 0.45,
        "champion_score": 0.4,
        "candidate_accuracy": 0.68,
        "champion_accuracy": 0.7,
        "promoted": True,
        "reason": "f1 improved and inference passed",
    }
    assert client.post("/training-runs", json=payload).status_code == 201
    with database.SessionLocal() as session:
        row = session.scalar(select(models.TrainingRun).filter_by(training_run_id="f1-comparison"))
        assert row.primary_metric == "f1" and row.candidate_score == 0.45
