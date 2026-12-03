"""Predict flight delays from a single flight or an uploaded CSV."""

import os

import pandas as pd
import requests
import streamlit as st
from csv_export import download_csv

API_URL = os.getenv("API_URL", "http://api:8000")
API_TIMEOUT_SECONDS = 120

TEXT_FEATURES = ["airline", "origin_airport", "destination_airport"]
NUMBER_FEATURES = {
    "departure_hour": int,
    "day_of_week": int,
    "distance": float,
}
FEATURES = TEXT_FEATURES + list(NUMBER_FEATURES)

AIRLINES = [
    "AA",
    "AS",
    "B6",
    "DL",
    "EV",
    "F9",
    "HA",
    "MQ",
    "NK",
    "OO",
    "UA",
    "US",
    "VX",
    "WN",
]
DAYS = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
]

MAX_DISTANCE_MILES = 5000.0
MAX_DEPARTURE_HOUR = 23
MAX_HHMM = 2359
MINUTES_PER_HOUR = 60
HHMM_HOUR_DIVISOR = 100

RAW_COLUMN_NAMES = {
    "AIRLINE": "airline",
    "ORIGIN_AIRPORT": "origin_airport",
    "DESTINATION_AIRPORT": "destination_airport",
    "DAY_OF_WEEK": "day_of_week",
    "DISTANCE": "distance",
    "DEPARTURE_HOUR": "departure_hour",
}


def predict_and_show(features: list[dict]) -> None:
    """Request predictions, display results and offer a CSV download."""
    try:
        response = requests.post(
            f"{API_URL}/predict",
            json={"features": features, "source": "webapp"},
            timeout=API_TIMEOUT_SECONDS,
        )
    except requests.RequestException as exc:
        st.error(f"The API is not reachable: {exc}")
        return

    if response.status_code != 200:
        st.error(f"API error {response.status_code}: {response.text}")
        return

    body = response.json()
    table = pd.DataFrame(body["predictions"])
    table["probability"] = (table["probability"] * 100).round(1).astype(str) + " %"
    table["model_version"] = body["model_version"]

    st.success(f"{body['count']} prediction(s)")
    st.dataframe(table, use_container_width=True, hide_index=True)
    download_csv(table, "flight_predictions.csv")


def clean_upload(raw: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Normalize uploaded columns and return valid rows plus rejected count."""
    df = raw.rename(columns=RAW_COLUMN_NAMES)

    if "departure_hour" not in df.columns and "SCHEDULED_DEPARTURE" in df.columns:
        hhmm = pd.to_numeric(df["SCHEDULED_DEPARTURE"], errors="coerce")
        valid_time = (
            hhmm.between(0, MAX_HHMM)
            & hhmm.mod(HHMM_HOUR_DIVISOR).lt(MINUTES_PER_HOUR)
            & hhmm.mod(1).eq(0)
        )
        df["departure_hour"] = (hhmm // HHMM_HOUR_DIVISOR).where(valid_time)

    missing = [column for column in FEATURES if column not in df.columns]
    if missing:
        raise ValueError(f"Missing column(s): {', '.join(missing)}")

    df = df[FEATURES].copy()

    for column in TEXT_FEATURES:
        df[column] = df[column].astype("string").str.strip().str.upper()

    for column in NUMBER_FEATURES:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    is_valid = (
        df.notna().all(axis=1)
        & df["departure_hour"].between(0, MAX_DEPARTURE_HOUR)
        & df["day_of_week"].between(1, len(DAYS))
        & df["departure_hour"].mod(1).eq(0)
        & df["day_of_week"].mod(1).eq(0)
        & df["airline"].isin(AIRLINES)
        & df["origin_airport"].str.fullmatch(r"[A-Z]{3}")
        & df["destination_airport"].str.fullmatch(r"[A-Z]{3}")
        & df["origin_airport"].ne(df["destination_airport"])
        & df["distance"].between(
            0,
            MAX_DISTANCE_MILES,
            inclusive="right",
        )
    ).fillna(False)

    return df[is_valid], int((~is_valid).sum())


def to_json_records(df: pd.DataFrame) -> list[dict]:
    """Convert rows to JSON-compatible Python values."""
    return [
        {column: NUMBER_FEATURES.get(column, str)(value) for column, value in row.items()}
        for row in df.to_dict(orient="records")
    ]


def single_prediction_section() -> None:
    """Render the single-flight prediction form."""
    st.subheader("Single prediction")

    with st.form("single"):
        col1, col2, col3 = st.columns(3)

        airline = col1.selectbox(
            "Airline",
            AIRLINES,
            index=AIRLINES.index("AA"),
        )
        origin = col2.text_input(
            "Origin airport (IATA)",
            "JFK",
            max_chars=3,
        )
        destination = col3.text_input(
            "Destination airport (IATA)",
            "LAX",
            max_chars=3,
        )

        col4, col5, col6 = st.columns(3)

        hour = col4.slider(
            "Departure hour",
            0,
            MAX_DEPARTURE_HOUR,
            8,
        )
        day = col5.selectbox(
            "Day of week",
            range(1, len(DAYS) + 1),
            format_func=lambda value: DAYS[value - 1],
        )
        distance = col6.number_input(
            "Distance (miles)",
            min_value=1.0,
            max_value=MAX_DISTANCE_MILES,
            value=2475.0,
        )

        submitted = st.form_submit_button("Predict", type="primary")

    if not submitted:
        return

    flight = {
        "airline": airline,
        "origin_airport": origin.strip().upper(),
        "destination_airport": destination.strip().upper(),
        "departure_hour": hour,
        "day_of_week": day,
        "distance": distance,
    }
    predict_and_show([flight])


def batch_prediction_section() -> None:
    """Render CSV upload, validation and batch prediction controls."""
    st.subheader("Batch prediction (CSV)")
    st.caption(
        "Columns: airline, origin_airport, destination_airport, "
        "departure_hour, day_of_week, distance. The raw dataset format "
        "with SCHEDULED_DEPARTURE is accepted too. No label column needed."
    )

    uploaded = st.file_uploader("CSV file", type="csv")
    if uploaded is None:
        return

    try:
        rows, ignored = clean_upload(pd.read_csv(uploaded))
    except Exception as exc:  # noqa: BLE001
        st.error(f"Cannot use this file: {exc}")
        return

    if ignored:
        st.warning(f"{ignored} row(s) with missing or invalid values were ignored.")

    if rows.empty:
        st.info("No valid row to predict.")
        return

    if st.button(f"Predict {len(rows)} flight(s)", type="primary"):
        predict_and_show(to_json_records(rows))


def main() -> None:
    """Render single and batch prediction sections."""
    st.title("🔮 Prediction")
    single_prediction_section()
    st.divider()
    batch_prediction_section()


main()
