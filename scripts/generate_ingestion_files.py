r"""Keep the pipelines busy: drop a new 10-row file into data/raw_data every N seconds.

Each file is 10 random clean rows; with probability ``--error_rate`` the file gets
random errors (every error type, including occasionally a missing column). Use it
in the weeks before the defense so the Grafana dashboards have history.

Usage:
    python scripts/generate_ingestion_files.py data/raw/flights_clean.csv \
        --interval 60 --error_rate 0.4
    python scripts/generate_ingestion_files.py data/raw/flights_clean.csv --count 30 --interval 0
"""

import argparse
import sys
import time
import uuid
from pathlib import Path

import numpy as np
import pandas as pd

# The scripts reuse the shared helpers of airflow/dags/utils (one definition only).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from inject_errors import ROW_ERRORS, inject_errors  # noqa: E402
from utils.data_io import write_csv  # noqa: E402

ROWS_PER_FILE = 10
MAX_ROW_ERROR_PROBABILITY = 0.25
MISSING_COLUMN_PROBABILITY = 0.05


def make_file(
    pool: pd.DataFrame, folder: Path, error_rate: float, rng: np.random.Generator
) -> Path:
    """Write one file of 10 random rows, with random errors in ``error_rate`` of the files."""
    rows = pool.sample(ROWS_PER_FILE, random_state=int(rng.integers(1_000_000)))
    if rng.random() < error_rate:
        probabilities = {
            name: float(rng.uniform(0.0, MAX_ROW_ERROR_PROBABILITY)) for name in ROW_ERRORS
        }
        probabilities["missing_column"] = MISSING_COLUMN_PROBABILITY
        rows = inject_errors(rows, probabilities, rng)
    name = f"flights_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}.csv"
    return write_csv(rows, folder, name)


def main():
    """Parse the arguments and drop files until --count is reached (or forever)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("clean_dataset")
    parser.add_argument("--output", default="data/raw_data")
    parser.add_argument("--interval", type=float, default=60, help="seconds between files")
    parser.add_argument("--error_rate", type=float, default=0.4, help="share of files with errors")
    parser.add_argument(
        "--count", type=int, default=0, help="stop after N files (0 = run forever)"
    )
    args = parser.parse_args()

    pool = pd.read_csv(args.clean_dataset)
    folder = Path(args.output)
    rng = np.random.default_rng()
    made = 0
    while args.count == 0 or made < args.count:
        print(f"wrote {make_file(pool, folder, args.error_rate, rng)}")
        made += 1
        if args.count == 0 or made < args.count:
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
