"""The 5 defense demo files have the expected criticality."""

import pandas as pd
from utils.validation import validate_file

from scripts.make_demo_files import make_demo_files


def test_demo_files(clean_flights, tmp_path):
    files = {p.name: p for p in make_demo_files(clean_flights, tmp_path)}
    assert sorted(files) == [
        "demo_1_all_errors.csv",
        "demo_2_clean.csv",
        "demo_3_clean.csv",
        "demo_4_clean.csv",
        "demo_5_mixed.csv",
    ]
    expected = {
        "demo_1_all_errors.csv": "high",
        "demo_2_clean.csv": "none",
        "demo_5_mixed.csv": "medium",
    }
    for name, level in expected.items():
        result = validate_file(pd.read_csv(files[name], dtype=str), str(tmp_path / "reports"))
        assert result["criticality"] == level, name
    assert (
        validate_file(
            pd.read_csv(files["demo_5_mixed.csv"], dtype=str), str(tmp_path / "reports")
        )["invalid_rows"]
        == 4
    )
