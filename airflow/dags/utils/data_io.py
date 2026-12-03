"""Small file / dataframe helpers used by the DAGs (no Airflow import -> unit-testable)."""

from __future__ import annotations

import io
import os
from pathlib import Path

import pandas as pd

from utils.dataset import departure_hour


def read_csv_as_text(content: str) -> pd.DataFrame:
    """Parse CSV text keeping every value as text (types are validated by Great Expectations)."""
    return pd.read_csv(io.StringIO(content), dtype=str, keep_default_na=True)


def write_csv(
    df: pd.DataFrame, folder: Path, file_name: str, *, replace_existing: bool = False
) -> Path:
    """Write atomically (tmp file + rename) and never overwrite an existing file."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / file_name
    counter = 1
    while target.exists() and not replace_existing:
        target = folder / f"{Path(file_name).stem}_{counter}.csv"
        counter += 1
    tmp = folder / f".{target.name}.tmp"
    df.to_csv(tmp, index=False)
    os.replace(tmp, target)
    return target


def split_rows(df: pd.DataFrame, validation: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(good rows, bad rows) using the row positions found by Great Expectations."""
    return df.iloc[validation["valid_index"]], df.iloc[validation["invalid_index"]]


def to_api_features(df: pd.DataFrame) -> list[dict]:
    """Ingested columns -> JSON body of POST /predict.

    Values are native Python types and rows that cannot be predicted are dropped.
    """
    features = pd.DataFrame(
        {
            "airline": df["AIRLINE"].astype(str).str.strip(),
            "origin_airport": df["ORIGIN_AIRPORT"].astype(str).str.strip(),
            "destination_airport": df["DESTINATION_AIRPORT"].astype(str).str.strip(),
            "departure_hour": departure_hour(df["SCHEDULED_DEPARTURE"]),
            "day_of_week": pd.to_numeric(df["DAY_OF_WEEK"], errors="coerce"),
            "distance": pd.to_numeric(df["DISTANCE"], errors="coerce"),
        }
    ).dropna()
    return [
        {
            "airline": row.airline,
            "origin_airport": row.origin_airport,
            "destination_airport": row.destination_airport,
            "departure_hour": int(row.departure_hour),
            "day_of_week": int(row.day_of_week),
            "distance": float(row.distance),
        }
        for row in features.itertuples(index=False)
    ]


def select_prediction_files(folder: Path, names: list[str], row_limit: int = 10_000) -> list[str]:
    """Select whole pending files that fit one API batch; leave the rest for later."""
    if row_limit < 1:
        raise ValueError("row_limit must be positive")
    selected, rows = [], 0
    for name in names:
        count = len(pd.read_csv(folder / name, dtype=str))
        if not count or count > row_limit:
            raise ValueError(f"{name} has {count} rows; expected 1..{row_limit}")
        if rows + count > row_limit:
            break
        selected.append(name)
        rows += count
    return selected
