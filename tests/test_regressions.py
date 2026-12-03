"""Regression tests for production boundaries and immutable data partitions."""

import json
from types import SimpleNamespace

import pandas as pd
import pytest
from app.model_loader import ModelLoader
from app.schemas import FlightFeatures
from utils import alerts
from utils.training import build_frame, feature_keys
from utils.validation import validate_file

from scripts.prepare_dataset import prepare, save_partitions


@pytest.mark.parametrize(
    "column,value",
    [
        ("SCHEDULED_DEPARTURE", "1265"),
        ("SCHEDULED_DEPARTURE", "800.5"),
        ("DAY_OF_WEEK", "1.5"),
        ("DISTANCE", "inf"),
    ],
)
def test_gx_rejects_invalid_time_integer_and_nonfinite(clean_flights, tmp_path, column, value):
    frame = clean_flights.head(10).astype(str)
    frame.loc[0, column] = value
    result = validate_file(frame, str(tmp_path))
    assert 0 in result["invalid_index"]
    assert not result["gx_success"]
    assert result["report_path"]


def test_partition_identity_is_disjoint_and_cannot_be_overwritten(clean_flights, tmp_path):
    clean = prepare(clean_flights)
    stream_path, training = tmp_path / "stream.csv", tmp_path / "training"
    manifest = save_partitions(clean, stream_path, training)
    frames = [pd.read_csv(stream_path)] + [
        pd.read_csv(training / f"{name}.csv") for name in ("base_train", "test_set")
    ]
    keys = [set(feature_keys(build_frame(frame))) for frame in frames]
    assert not (keys[0] & keys[1] or keys[0] & keys[2] or keys[1] & keys[2])
    assert sum(len(frame) for frame in frames) == len(clean)
    assert json.loads((training / "manifest.json").read_text()) == manifest
    with pytest.raises(FileExistsError):
        save_partitions(clean, stream_path, training)


def test_snapshot_retains_old_model_and_version_after_swap():
    loader = ModelLoader()
    old, new = object(), object()
    loader._swap(old, "v1", "mlflow")
    snapshot = loader.snapshot()
    loader._swap(new, "v2", "mlflow")
    assert snapshot == (old, "v1", "mlflow")
    assert loader.snapshot() == (new, "v2", "mlflow")


@pytest.mark.parametrize("code,accepted", [(202, True), (400, False), (500, False)])
def test_webhook_http_errors_are_not_reported_as_delivered(monkeypatch, code, accepted):
    monkeypatch.setattr(
        alerts.requests,
        "post",
        lambda *a, **k: SimpleNamespace(status_code=code, text="test response"),
    )
    assert alerts.post_to_teams("https://example.invalid/webhook", {}) is accepted


@pytest.mark.parametrize(
    "change",
    [
        {"distance": float("inf")},
        {"origin_airport": "123"},
        {"destination_airport": "JFK"},
        {"day_of_week": 1.5},
    ],
)
def test_api_boundary_rejects_invalid_features(change):
    flight = {
        "airline": "AA",
        "origin_airport": "JFK",
        "destination_airport": "LAX",
        "departure_hour": 8,
        "day_of_week": 3,
        "distance": 2475,
    }
    with pytest.raises(ValueError):
        FlightFeatures(**(flight | change))
