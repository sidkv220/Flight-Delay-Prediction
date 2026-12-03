"""Shared test setup: import paths, test database and a clean flights fixture."""

import os
import sys

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for path in (ROOT, os.path.join(ROOT, "airflow", "dags"), os.path.join(ROOT, "model_service")):
    if path not in sys.path:
        sys.path.insert(0, path)

# The API reads DATABASE_URL when imported; tests use a local SQLite file.
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(ROOT, ".pytest_api.db"))


@pytest.fixture
def clean_flights() -> pd.DataFrame:
    """60 valid flights (known airlines/airports, origin != destination, plausible values)."""
    rows = 60
    rng = np.random.default_rng(0)
    airports = ["ATL", "ORD", "DFW", "DEN", "LAX", "SFO", "JFK", "SEA", "BOS", "MIA"]
    origins = rng.choice(airports, rows)
    return pd.DataFrame(
        {
            "AIRLINE": rng.choice(["AA", "DL", "UA", "WN"], rows),
            "ORIGIN_AIRPORT": origins,
            "DESTINATION_AIRPORT": [
                airports[(airports.index(origin) + 1) % len(airports)] for origin in origins
            ],
            "SCHEDULED_DEPARTURE": rng.integers(5, 23, rows) * 100 + rng.integers(0, 60, rows),
            "DAY_OF_WEEK": rng.integers(1, 8, rows),
            "DISTANCE": rng.integers(100, 2500, rows),
            "DEPARTURE_DELAY": rng.integers(-10, 120, rows),
        }
    )
