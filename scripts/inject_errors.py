r"""Inject data-quality errors into a clean flights CSV, with a probability per error type.

Each error type is applied to every row independently with its own probability,
so every generated file has a different mix of problems (realistic dashboards).
The number of rows never changes (duplicates overwrite an existing row).

Error type          Category      Level  Example
null                completeness  row    AIRLINE is empty
out_of_range        validity      row    DISTANCE = -500 or DAY_OF_WEEK = 9
invalid_category    consistency   row    AIRLINE = "ZZ", ORIGIN_AIRPORT = "XYZ"
missing_column      schema        file   the DISTANCE column is removed
wrong_type          type          row    DISTANCE = "abc"
duplicate           consistency   row    the row is a copy of another row
cross_field         consistency   row    DESTINATION_AIRPORT == ORIGIN_AIRPORT
format_mismatch     validity      row    ORIGIN_AIRPORT = "jfk1"
impossible_value    validity      row    DEPARTURE_DELAY = -999

Usage:
    python scripts/inject_errors.py data/raw/flights_clean.csv data/raw/flights_with_errors.csv \
        --all 0.03 --missing_column 0.0
    python scripts/inject_errors.py in.csv out.csv --null 0.1 --wrong_type 0.05 --seed 7
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# The scripts reuse the shared helpers of airflow/dags/utils (one definition only).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from utils.dataset import AIRPORT_COLUMNS, NUMERIC_COLUMNS, RAW_COLUMNS  # noqa: E402

ROW_ERRORS = [
    "null",
    "out_of_range",
    "invalid_category",
    "wrong_type",
    "duplicate",
    "cross_field",
    "format_mismatch",
    "impossible_value",
]
ERROR_TYPES = ROW_ERRORS + ["missing_column"]


# (column, bad value) pairs used by the injectors
OUT_OF_RANGE_VALUES = [
    ("DISTANCE", -500),
    ("DISTANCE", 99999),
    ("DAY_OF_WEEK", 9),
    ("SCHEDULED_DEPARTURE", 2575),
]
UNKNOWN_CATEGORIES = [("AIRLINE", "ZZ"), ("ORIGIN_AIRPORT", "XYZ"), ("DESTINATION_AIRPORT", "QQQ")]
IMPOSSIBLE_DELAY = -999


def check_probability(probability: float) -> None:
    """Raise ValueError when the probability is outside [0, 1]."""
    if not 0.0 <= probability <= 1.0:
        raise ValueError(f"probability must be between 0 and 1, got {probability}")


def pick_rows(df: pd.DataFrame, probability: float, rng: np.random.Generator) -> np.ndarray:
    """Positions of the rows hit by an error (each row independently)."""
    check_probability(probability)
    return np.flatnonzero(rng.random(len(df)) < probability)


def set_value(df: pd.DataFrame, rows, column: str, values) -> None:
    """Write values at row positions (column turned into object to accept any type)."""
    df[column] = df[column].astype(object)
    df.loc[df.index[rows], column] = values


def inject_null(df, probability, rng):
    """Inject completeness errors: empty a random required column."""
    for row in pick_rows(df, probability, rng):
        set_value(df, [row], rng.choice(RAW_COLUMNS), None)
    return df


def inject_out_of_range(df, probability, rng):
    """Inject validity errors: a value outside its plausible range."""
    for row in pick_rows(df, probability, rng):
        column, value = OUT_OF_RANGE_VALUES[rng.integers(len(OUT_OF_RANGE_VALUES))]
        set_value(df, [row], column, value)
    return df


def inject_invalid_category(df, probability, rng):
    """Inject consistency errors: an airline or airport code that does not exist."""
    for row in pick_rows(df, probability, rng):
        column, value = UNKNOWN_CATEGORIES[rng.integers(len(UNKNOWN_CATEGORIES))]
        set_value(df, [row], column, value)
    return df


def inject_wrong_type(df, probability, rng):
    """Inject type errors: text ('abc') in a numeric column."""
    for row in pick_rows(df, probability, rng):
        set_value(df, [row], NUMERIC_COLUMNS[rng.integers(len(NUMERIC_COLUMNS))], "abc")
    return df


def inject_duplicate(df, probability, rng):
    """Inject duplicates: overwrite the row with a copy of another row (same row count)."""
    if len(df) < 2:
        return df
    for row in pick_rows(df, probability, rng):
        other_row = (row + 1 + rng.integers(len(df) - 1)) % len(df)  # any row but itself
        df.iloc[row] = df.iloc[other_row].copy()
    return df


def inject_cross_field(df, probability, rng):
    """Inject cross-field errors: destination airport equal to the origin airport."""
    rows = pick_rows(df, probability, rng)
    set_value(df, rows, "DESTINATION_AIRPORT", df.loc[df.index[rows], "ORIGIN_AIRPORT"].values)
    return df


def inject_format_mismatch(df, probability, rng):
    """Inject format mismatches: an airport code that is not 3 upper-case letters."""
    for row in pick_rows(df, probability, rng):
        column = AIRPORT_COLUMNS[rng.integers(len(AIRPORT_COLUMNS))]
        set_value(df, [row], column, str(df.loc[df.index[row], column]).lower() + "1")
    return df


def inject_impossible_value(df, probability, rng):
    """Inject impossible values: a departure delay of -999 minutes."""
    set_value(df, pick_rows(df, probability, rng), "DEPARTURE_DELAY", IMPOSSIBLE_DELAY)
    return df


def inject_missing_column(df, probability, rng, column: str = "DISTANCE"):
    """File-level error: drop one required column."""
    check_probability(probability)
    if rng.random() < probability:
        df = df.drop(columns=[column])
    return df


INJECTORS = {
    "null": inject_null,
    "out_of_range": inject_out_of_range,
    "invalid_category": inject_invalid_category,
    "wrong_type": inject_wrong_type,
    "duplicate": inject_duplicate,
    "cross_field": inject_cross_field,
    "format_mismatch": inject_format_mismatch,
    "impossible_value": inject_impossible_value,
}


def inject_errors(
    df: pd.DataFrame,
    probabilities: dict[str, float],
    rng: np.random.Generator | None = None,
    missing_column: str = "DISTANCE",
) -> pd.DataFrame:
    """Return a corrupted COPY of ``df``. ``probabilities`` maps error type -> probability."""
    rng = rng or np.random.default_rng()
    unknown = set(probabilities) - set(ERROR_TYPES)
    if unknown:
        raise ValueError(f"unknown error type(s): {sorted(unknown)}; choose from {ERROR_TYPES}")
    df = df.copy().reset_index(drop=True)
    for name in ROW_ERRORS:  # fixed order -> reproducible with a seed
        if probabilities.get(name, 0) > 0:
            df = INJECTORS[name](df, probabilities[name], rng)
    if probabilities.get("missing_column", 0) > 0:
        df = inject_missing_column(df, probabilities["missing_column"], rng, missing_column)
    return df


def main():
    """Command line entry point (see the module docstring)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("input", help="clean CSV")
    parser.add_argument("output", help="CSV with errors to create")
    parser.add_argument(
        "--all",
        type=float,
        default=None,
        help="same probability for every ROW error type (missing_column excluded)",
    )
    for name in ERROR_TYPES:
        parser.add_argument(f"--{name}", type=float, default=None, help=f"probability of '{name}'")
    parser.add_argument("--missing_column_name", default="DISTANCE", choices=RAW_COLUMNS)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    probabilities = dict.fromkeys(ROW_ERRORS, args.all) if args.all is not None else {}
    for name in ERROR_TYPES:
        if getattr(args, name) is not None:
            probabilities[name] = getattr(args, name)
    if not probabilities:
        parser.error("give at least one probability (e.g. --all 0.05)")

    df = pd.read_csv(args.input)
    out = inject_errors(
        df, probabilities, np.random.default_rng(args.seed), args.missing_column_name
    )
    out.to_csv(args.output, index=False)
    print(f"{len(out)} rows written to {args.output} with error probabilities {probabilities}")


if __name__ == "__main__":
    main()
