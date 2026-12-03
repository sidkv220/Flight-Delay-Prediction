"""Helpers used by the DAGs: file split/write, API payload, Teams alerts."""

import pandas as pd
from utils import alerts
from utils.data_io import read_csv_as_text, split_rows, to_api_features, write_csv
from utils.dataset import RAW_COLUMNS

HEADER = ",".join(RAW_COLUMNS)
CSV = (
    HEADER
    + """
AA,JFK,LAX,0830,3,2475,5
DL,ATL,ORD,2359,1,606,0
UA,SFO,DEN,abc,5,967,22
"""
)


def test_read_keeps_text_and_split_rows():
    df = read_csv_as_text(CSV)
    assert df.loc[0, "SCHEDULED_DEPARTURE"] == "0830"  # kept as text
    good, bad = split_rows(df, {"valid_index": [0, 1], "invalid_index": [2]})
    assert list(good.index) == [0, 1] and list(bad.index) == [2]


def test_write_csv_never_overwrites(tmp_path):
    df = pd.DataFrame({"a": [1]})
    first = write_csv(df, tmp_path, "file.csv")
    second = write_csv(df, tmp_path, "file.csv")
    assert first.name == "file.csv" and second.name == "file_1.csv"
    assert not list(tmp_path.glob(".*.tmp"))


def test_api_payload_uses_native_types_and_drops_bad_rows():
    features = to_api_features(read_csv_as_text(CSV))
    assert features == [
        {
            "airline": "AA",
            "origin_airport": "JFK",
            "destination_airport": "LAX",
            "departure_hour": 8,
            "day_of_week": 3,
            "distance": 2475.0,
        },
        {
            "airline": "DL",
            "origin_airport": "ATL",
            "destination_airport": "ORD",
            "departure_hour": 23,
            "day_of_week": 1,
            "distance": 606.0,
        },
    ]
    assert all(type(f["departure_hour"]) is int for f in features)


def _result(level):
    return {
        "criticality": level,
        "invalid_rows": 4,
        "total_rows": 10,
        "invalid_pct": 40.0,
        "missing_columns": [],
        "error_breakdown": {"unknown_airline": 4},
        "report_path": "gx/uncommitted/data_docs/local_site/validations/x.html",
    }


def test_only_medium_and_high_criticality_alert(monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "post_to_teams", lambda url, payload: sent.append(payload) or True)
    for level in ("none", "low", "LOW"):
        assert alerts.send_data_quality_alert("f.csv", _result(level)) is False
    assert alerts.send_data_quality_alert("f.csv", _result("medium"))
    assert alerts.send_data_quality_alert("f.csv", _result("HIGH"))
    assert len(sent) == 2


def test_alert_card_contains_clickable_report(monkeypatch):
    monkeypatch.setenv("REPORTS_BASE_URL", "http://localhost:8085/")
    sent = []
    monkeypatch.setattr(alerts, "post_to_teams", lambda url, payload: sent.append(payload) or True)
    alerts.send_data_quality_alert("f.csv", _result("high"))
    card = sent[0]["attachments"][0]["content"]
    link = "http://localhost:8085/reports/gx/uncommitted/data_docs/local_site/validations/x.html"
    assert card["actions"][0]["url"] == link
    facts = {f["title"]: f["value"] for f in card["body"][1]["facts"]}
    assert facts["Criticality"] == "HIGH" and facts["Invalid rows"] == "4/10 (40.0%)"


def test_no_webhook_only_logs():
    assert alerts.post_to_teams("", {"text": "x"}) is False


def test_prediction_backlog_is_selected_without_losing_pending_files(tmp_path):
    from utils.data_io import select_prediction_files

    row = pd.DataFrame({"distance": range(10)})
    names = [f"batch_{index:04d}.csv" for index in range(1001)]
    for name in names:
        row.to_csv(tmp_path / name, index=False)
    first = select_prediction_files(tmp_path, names)
    assert len(first) == 1000
    remaining = [name for name in names if name not in set(first)]
    assert select_prediction_files(tmp_path, remaining) == [names[-1]]
    assert len(list(tmp_path.glob("*.csv"))) == 1001


def test_single_oversized_file_is_not_silently_truncated(tmp_path):
    import pytest
    from utils.data_io import select_prediction_files

    pd.DataFrame({"value": range(11)}).to_csv(tmp_path / "oversized.csv", index=False)
    with pytest.raises(ValueError, match="expected 1..10"):
        select_prediction_files(tmp_path, ["oversized.csv"], row_limit=10)


def test_stack_checker_reports_airflow_http_failure(monkeypatch):
    import pytest

    from scripts import check_stack

    monkeypatch.setattr(check_stack, "http", lambda *a, **k: (401, {"detail": "unauthorized"}))
    airflow = check_stack.Airflow.__new__(check_stack.Airflow)
    airflow.headers = {}
    with pytest.raises(RuntimeError, match="401"):
        airflow.get("/dags")


def test_requested_training_cannot_pass_when_skipped(monkeypatch):
    from types import SimpleNamespace

    from scripts import check_stack

    monkeypatch.setattr(check_stack, "failures", 0)
    airflow = SimpleNamespace(
        trigger=lambda name: "run-id",
        wait=lambda *a: "success",
        task_states=lambda *a: {"load_data": "skipped"},
    )
    check_stack.run_training({}, airflow)
    assert check_stack.failures == 1
