"""Data scripts: error injection (and its detection by GX) and dataset split."""

import numpy as np
import pandas as pd
import pytest
from utils.validation import validate_file

from scripts.inject_errors import ERROR_TYPES, ROW_ERRORS, inject_errors
from scripts.split_dataset import split_dataset


def test_at_least_seven_error_types():
    assert len(ERROR_TYPES) >= 7


@pytest.mark.parametrize("error_type", ROW_ERRORS)
def test_row_errors_keep_row_count_and_are_detected_by_gx(clean_flights, error_type, tmp_path):
    dirty = inject_errors(clean_flights.head(10), {error_type: 1.0}, np.random.default_rng(1))
    assert len(dirty) == 10
    result = validate_file(
        dirty.astype(str).replace("None", None).replace("nan", None), str(tmp_path)
    )
    assert result["invalid_rows"] > 0, f"{error_type} was not detected"


def test_missing_column_is_file_level(clean_flights):
    dirty = inject_errors(
        clean_flights, {"missing_column": 1.0}, np.random.default_rng(1), missing_column="AIRLINE"
    )
    assert "AIRLINE" not in dirty.columns and len(dirty) == len(clean_flights)


def test_probability_zero_changes_nothing(clean_flights):
    unchanged = inject_errors(clean_flights, dict.fromkeys(ERROR_TYPES, 0.0))
    pd.testing.assert_frame_equal(unchanged, clean_flights)


def test_invalid_arguments_raise(clean_flights):
    with pytest.raises(ValueError):
        inject_errors(clean_flights, {"null": 1.5})
    with pytest.raises(ValueError):
        inject_errors(clean_flights, {"not_an_error": 0.1})


def test_split_creates_exactly_ten_rows_per_file(clean_flights, tmp_path):
    source = tmp_path / "dataset.csv"
    clean_flights.to_csv(source, index=False)
    files = split_dataset(str(source), str(tmp_path / "raw_data"), 5)
    assert len(files) == 5
    assert all(len(pd.read_csv(f)) == 10 for f in files)
    with pytest.raises(ValueError):
        split_dataset(str(source), str(tmp_path / "raw_data"), 7)  # only 60 rows


def test_preparation_rejects_impossible_times_without_truncating_values(clean_flights):
    from scripts.prepare_dataset import prepare

    raw = clean_flights.head(6).astype(object)
    raw.loc[0, "SCHEDULED_DEPARTURE"] = 1265
    raw.loc[1, "DAY_OF_WEEK"] = 1.5
    raw.loc[2, "AIRLINE"] = "ZZ"
    raw.loc[3, "DISTANCE"] = "abc"
    raw.loc[4, "DISTANCE"] = 1234.5
    cleaned = prepare(raw)
    assert len(cleaned) == 2 and 1234.5 in cleaned["DISTANCE"].tolist()


def test_environment_setup_is_private_and_never_overwrites(tmp_path):
    import base64

    from scripts.setup_env import create_env

    template = tmp_path / "example"
    template.write_text("# local settings\nPOSTGRES_PASSWORD=change-me\nAIRFLOW_FERNET_KEY=x\n")
    destination = tmp_path / ".env"
    create_env(template, destination)
    content = destination.read_text()
    values = dict(line.split("=", 1) for line in content.splitlines() if "=" in line)
    assert len(values["POSTGRES_PASSWORD"]) == 32 and "change-me" not in content
    assert len(base64.urlsafe_b64decode(values["AIRFLOW_FERNET_KEY"])) == 32
    with pytest.raises(FileExistsError):
        create_env(template, destination)
    assert destination.read_text() == content
