r"""Step 1 — build the clean dataset used by every other script.

Reads the Kaggle "2015 Flight Delays and Cancellations" file (flights.csv, ~5.8M rows),
keeps the 7 columns the project uses, drops incomplete rows, keeps only 3-letter
IATA airport codes (October 2015 rows use numeric DOT codes) and optionally samples.

Usage:
    python scripts/prepare_dataset.py data/raw/flights.csv data/raw/flights_clean.csv \
        --sample 200000
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

import pandas as pd

# The scripts reuse the shared helpers of airflow/dags/utils (one definition only).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from utils.dataset import (  # noqa: E402
    AIRLINES,
    AIRPORT_COLUMNS,
    NUMERIC_COLUMNS,
    RAW_COLUMNS,
    departure_hour,
)
from utils.training import build_frame, feature_keys  # noqa: E402

PARTITION_BUCKETS = 100
TEST_BUCKETS = 20
BASE_BUCKETS = 40
SPLIT_SEED = 42


def save_partitions(df: pd.DataFrame, output: Path, training_dir: Path) -> dict:
    """Write disjoint base/holdout/stream groups once, with a reproducibility manifest."""
    targets = [output, training_dir / "base_train.csv", training_dir / "test_set.csv"]
    if any(path.exists() for path in targets):
        raise FileExistsError("Partition files already exist; use a new directory for a new split")
    df = df.reset_index(drop=True)
    frame = build_frame(df)
    if len(frame) != len(df):
        raise ValueError("Partition input contains unusable rows; run prepare() first")
    keys = feature_keys(frame)
    buckets = keys.map(lambda key: int(key[:8], 16) % PARTITION_BUCKETS)
    partitions = {
        "test_set": df[buckets < TEST_BUCKETS],
        "base_train": df[(buckets >= TEST_BUCKETS) & (buckets < BASE_BUCKETS)],
        "stream": df[buckets >= BASE_BUCKETS],
    }
    if any(part.empty for part in partitions.values()):
        raise ValueError("Not enough distinct records to produce all three partitions")
    training_dir.mkdir(parents=True, exist_ok=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    manifest = {"seed": SPLIT_SEED, "identity": "SHA256 of normalized inference features"}
    for name, part in partitions.items():
        path = output if name == "stream" else training_dir / f"{name}.csv"
        part.to_csv(path, index=False)
        manifest[name] = {
            "rows": len(part),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
    (training_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    """Keep complete rows with 3-letter airport codes, as whole numbers, without duplicates."""
    df = df[RAW_COLUMNS].dropna()
    for col in AIRPORT_COLUMNS:
        df = df[df[col].astype(str).str.fullmatch(r"[A-Z]{3}")]
    df = df[df["ORIGIN_AIRPORT"] != df["DESTINATION_AIRPORT"]]
    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    valid = (
        df["AIRLINE"].isin(AIRLINES)
        & departure_hour(df["SCHEDULED_DEPARTURE"]).notna()
        & df["DAY_OF_WEEK"].between(1, 7)
        & df["DAY_OF_WEEK"].mod(1).eq(0)
        & df["DISTANCE"].between(1, 5000)
        & df["DEPARTURE_DELAY"].between(-120, 2000)
    )
    df = df[valid].astype({"SCHEDULED_DEPARTURE": int, "DAY_OF_WEEK": int})
    return df.drop_duplicates().reset_index(drop=True)


def main():
    """Command line entry point (see the module docstring)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("input", help="original Kaggle flights.csv")
    parser.add_argument("output", help="clean CSV to create")
    parser.add_argument("--sample", type=int, default=0, help="keep N random rows (0 = all)")
    parser.add_argument("--training-dir", default="data/training")
    args = parser.parse_args()

    df = prepare(pd.read_csv(args.input, usecols=RAW_COLUMNS, low_memory=False))
    if args.sample and len(df) > args.sample:
        df = df.sample(args.sample, random_state=42).reset_index(drop=True)
    result = save_partitions(df, Path(args.output), Path(args.training_dir))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
