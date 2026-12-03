"""Split a dataset into N files of EXACTLY 10 rows in the raw_data folder.

The arguments are the dataset path, the raw_data folder and the NUMBER OF FILES
(not the number of rows per file). Rows are shuffled and never cleaned here, so
errors injected beforehand by inject_errors.py are kept.

Usage:
    python scripts/split_dataset.py data/raw/flights_with_errors.csv data/raw_data 50
"""

import argparse
import sys
from pathlib import Path

import pandas as pd

# The scripts reuse the shared helpers of airflow/dags/utils (one definition only).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from utils.data_io import write_csv  # noqa: E402

ROWS_PER_FILE = 10


def split_dataset(
    input_path: str, output_dir: str, number_of_files: int, seed: int = 42
) -> list[Path]:
    """Shuffle the rows and write ``number_of_files`` files of 10 rows; return their paths."""
    if number_of_files < 1:
        raise ValueError("number_of_files must be at least 1")
    df = pd.read_csv(input_path, dtype=str, keep_default_na=False)
    available = len(df) // ROWS_PER_FILE
    if number_of_files > available:
        raise ValueError(f"{len(df)} rows can only make {available} files of {ROWS_PER_FILE} rows")

    df = df.sample(frac=1, random_state=seed).reset_index(drop=True)
    stem = Path(input_path).stem
    return [
        write_csv(
            df.iloc[i * ROWS_PER_FILE : (i + 1) * ROWS_PER_FILE],
            Path(output_dir),
            f"{stem}_{i + 1:04d}.csv",
        )
        for i in range(number_of_files)
    ]


def main():
    """Command line entry point (see the module docstring)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("dataset", help="CSV to split")
    parser.add_argument("raw_data_dir", help="output folder, e.g. data/raw_data")
    parser.add_argument("number_of_files", type=int, help="how many 10-row files to create")
    args = parser.parse_args()
    files = split_dataset(args.dataset, args.raw_data_dir, args.number_of_files)
    print(f"Created {len(files)} files of {ROWS_PER_FILE} rows in {args.raw_data_dir}")


if __name__ == "__main__":
    main()
