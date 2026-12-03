"""Great Expectations validation: criticality rule, row split and error statistics."""

import io

import pandas as pd
import pytest
from utils.dataset import RAW_COLUMNS
from utils.validation import EXPECTED_COLUMNS, criticality, validate_file

HEADER = ",".join(RAW_COLUMNS)
CLEAN = (
    HEADER
    + """
AA,JFK,LAX,800,3,2475,5
DL,ATL,ORD,700,1,606,0
UA,SFO,DEN,1530,5,967,22
WN,LAS,PHX,945,7,256,-3
B6,BOS,MCO,1210,2,1121,40
AS,SEA,ANC,600,4,1448,1
NK,FLL,ATL,1800,6,581,12
EV,ORD,MSP,2105,1,334,-8
F9,DEN,SLC,1340,3,391,7
MQ,DFW,AUS,1100,2,190,0
"""
)


def frame(text=CLEAN):
    return pd.read_csv(io.StringIO(text), dtype=str)


@pytest.fixture(scope="module")
def reports(tmp_path_factory):
    return str(tmp_path_factory.mktemp("reports"))


@pytest.mark.parametrize(
    "pct, missing, expected",
    [
        (0, [], "none"),
        (5, [], "low"),
        (9.99, [], "low"),
        (10, [], "medium"),
        (50, [], "medium"),
        (50.01, [], "high"),
        (100, [], "high"),
        (0, ["DISTANCE"], "high"),
    ],
)
def test_criticality_rule(pct, missing, expected):
    assert criticality(pct, missing) == expected


def test_clean_file_has_no_error(reports):
    result = validate_file(frame(), reports)
    assert result["invalid_rows"] == 0
    assert result["valid_index"] == list(range(10))
    assert result["criticality"] == "none"
    assert result["report_path"].endswith(".html")


@pytest.mark.parametrize(
    "row, column, value, category, error_type",
    [
        (0, "AIRLINE", "", "completeness", "null_airline"),
        (1, "DISTANCE", "-500", "validity", "distance_out_of_range"),
        (2, "DEPARTURE_DELAY", "-999", "validity", "departure_delay_out_of_range"),
        (3, "AIRLINE", "ZZ", "consistency", "unknown_airline"),
        (4, "ORIGIN_AIRPORT", "XYZ", "consistency", "unknown_origin_airport"),
        (5, "DISTANCE", "abc", "type", "wrong_type_distance"),
        (6, "DESTINATION_AIRPORT", "lax1", "validity", "destination_airport_format_mismatch"),
        (7, "DESTINATION_AIRPORT", "ORD", "consistency", "same_origin_and_destination"),
    ],
)
def test_each_error_type_flags_exactly_its_row(reports, row, column, value, category, error_type):
    df = frame()
    df.loc[row, column] = value if value else None
    result = validate_file(df, reports)
    assert result["invalid_index"] == [row]
    assert result["error_breakdown"][error_type] >= 1
    assert result["category_counts"][category] >= 1
    assert result["criticality"] == "medium"  # 1 of 10 rows = 10 %


def test_duplicate_rows_are_flagged(reports):
    df = frame()
    df.iloc[9] = df.iloc[0]
    result = validate_file(df, reports)
    assert result["invalid_index"] == [0, 9]
    assert result["error_breakdown"]["duplicate_row"] == 2


def test_missing_column_makes_whole_file_invalid(reports):
    result = validate_file(frame().drop(columns=["DISTANCE"]), reports)
    assert result["missing_columns"] == ["DISTANCE"]
    assert result["invalid_rows"] == 10 and result["valid_rows"] == 0
    assert result["category_counts"]["schema"] == 1
    assert result["criticality"] == "high"


def test_mixed_file_is_split(reports):
    df = frame()
    for row in (1, 4, 7, 8):
        df.loc[row, "DAY_OF_WEEK"] = "9"
    result = validate_file(df, reports)
    assert result["invalid_index"] == [1, 4, 7, 8]
    assert result["valid_index"] == [0, 2, 3, 5, 6, 9]
    assert result["invalid_pct"] == 40.0
    assert result["criticality"] == "medium"


def test_expected_columns_contract():
    assert EXPECTED_COLUMNS == [
        "AIRLINE",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE",
        "DAY_OF_WEEK",
        "DISTANCE",
        "DEPARTURE_DELAY",
    ]
