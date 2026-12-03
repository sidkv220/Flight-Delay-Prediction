"""Create the 5 defense demo files (kept OUTSIDE raw_data until the demo).

    demo_1_all_errors.csv   every row invalid + a missing column -> HIGH alert, all to bad_data
    demo_2_clean.csv        valid rows only -> good_data, then scheduled predictions
    demo_3_clean.csv        valid rows only
    demo_4_clean.csv        valid rows only
    demo_5_mixed.csv        4 invalid rows / 6 valid -> MEDIUM alert, file split in two

Usage:
    python scripts/make_demo_files.py data/raw/flights_clean.csv data/demo_files
During the defense, copy them one by one into data/raw_data/.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def make_demo_files(pool: pd.DataFrame, folder: Path, seed: int = 7) -> list[Path]:
    """Write the 5 demo files into ``folder`` from 50 random clean rows; return their paths."""
    rng = np.random.default_rng(seed)
    folder.mkdir(parents=True, exist_ok=True)
    sample = pool.sample(50, random_state=seed).reset_index(drop=True)
    files = []

    # 1. only errors: every row broken in a different way, and the DISTANCE column is gone
    bad = sample.iloc[0:10].copy().astype(object)
    bad.loc[0, "AIRLINE"] = None
    bad.loc[1, "AIRLINE"] = "ZZ"
    bad.loc[2, "ORIGIN_AIRPORT"] = "XYZ"
    bad.loc[3, "DAY_OF_WEEK"] = 9
    bad.loc[4, "DEPARTURE_DELAY"] = -999
    bad.loc[5, "SCHEDULED_DEPARTURE"] = "abc"
    bad.loc[6, "DESTINATION_AIRPORT"] = bad.loc[6, "ORIGIN_AIRPORT"]
    bad.loc[7, "ORIGIN_AIRPORT"] = "jfk1"
    bad.loc[8, "DEPARTURE_DELAY"] = None
    bad.loc[9, "AIRLINE"] = "??"
    files.append(_write(bad.drop(columns=["DISTANCE"]), folder / "demo_1_all_errors.csv"))

    # 2-4. clean files
    for n, start in enumerate((10, 20, 30), start=2):
        files.append(_write(sample.iloc[start : start + 10], folder / f"demo_{n}_clean.csv"))

    # 5. mixed: 4 bad rows out of 10 (40% -> medium criticality)
    mixed = sample.iloc[40:50].copy().astype(object).reset_index(drop=True)
    mixed.loc[0, "DISTANCE"] = -500
    mixed.loc[1, "AIRLINE"] = None
    mixed.loc[2, "DAY_OF_WEEK"] = "abc"
    mixed.loc[3, "DESTINATION_AIRPORT"] = "QQQ"
    files.append(
        _write(
            mixed.sample(frac=1, random_state=int(rng.integers(100))), folder / "demo_5_mixed.csv"
        )
    )
    return files


def _write(df: pd.DataFrame, path: Path) -> Path:
    df.to_csv(path, index=False)
    return path


def main():
    """Command line entry point (see the module docstring)."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("clean_dataset")
    parser.add_argument("output_dir", nargs="?", default="data/demo_files")
    args = parser.parse_args()
    for path in make_demo_files(pd.read_csv(args.clean_dataset), Path(args.output_dir)):
        print(f"created {path}")


if __name__ == "__main__":
    main()
