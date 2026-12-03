"""Display past predictions with filters and CSV export."""

import os
from datetime import date, timedelta

import pandas as pd
import requests
import streamlit as st
from csv_export import download_csv

API_URL = os.getenv("API_URL", "http://api:8000")
SOURCES = ["all", "webapp", "scheduled"]
DEFAULT_DAYS_BACK = 7
API_TIMEOUT_SECONDS = 30
MIN_HISTORY_ROWS = 10
MAX_HISTORY_ROWS = 5000
DEFAULT_HISTORY_ROWS = 500
HISTORY_ROW_STEP = 10


def fetch_past_predictions(params: dict) -> tuple[list[dict], str | None]:
    """Return prediction rows or an API error message."""
    try:
        response = requests.get(
            f"{API_URL}/past-predictions",
            params=params,
            timeout=API_TIMEOUT_SECONDS,
        )
    except requests.RequestException as exc:
        return [], f"The API is not reachable: {exc}"

    if response.status_code != 200:
        return [], f"API error {response.status_code}: {response.text}"

    return response.json(), None


def show_predictions(rows: list[dict]) -> None:
    """Display prediction results and offer a CSV download."""
    table = pd.DataFrame(rows)
    table["created_at"] = pd.to_datetime(table["created_at"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    table["probability (%)"] = (table.pop("probability") * 100).round(1)

    st.success(f"{len(table)} prediction(s)")
    st.dataframe(table, use_container_width=True, hide_index=True)
    download_csv(table, "flight_predictions.csv")


def main() -> None:
    """Render history filters and retrieve matching predictions."""
    st.title("📜 Past Predictions")

    col1, col2, col3 = st.columns(3)
    start_date = col1.date_input(
        "Start date",
        date.today() - timedelta(days=DEFAULT_DAYS_BACK),
    )
    end_date = col2.date_input("End date", date.today())
    source = col3.selectbox("Prediction source", SOURCES)

    limit = st.slider(
        "Maximum number of rows",
        min_value=MIN_HISTORY_ROWS,
        max_value=MAX_HISTORY_ROWS,
        value=DEFAULT_HISTORY_ROWS,
        step=HISTORY_ROW_STEP,
    )

    if not st.button("Show predictions", type="primary"):
        return

    if start_date > end_date:
        st.error("The start date must be before or equal to the end date.")
        return

    rows, error = fetch_past_predictions(
        {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "source": source,
            "limit": limit,
        }
    )

    if error:
        st.error(error)
        return

    if not rows:
        st.info("No prediction for these filters.")
        return

    show_predictions(rows)


main()
