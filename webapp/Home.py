"""Streamlit entry point (home page).

Pages in pages/ appear in the sidebar:

    pages/1_Prediction.py        single prediction (form) + batch prediction (CSV upload)
    pages/2_Past_Predictions.py  history filtered by date range and prediction source

The webapp never loads the model nor connects to the database: everything goes
through the API (API_URL).
"""

import os

import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://api:8000")

st.set_page_config(page_title="Flight Delay Prediction", page_icon="✈️", layout="wide")
st.title("✈️ Flight Delay Prediction")
st.markdown(
    "Predicts the probability that a flight leaves **more than 15 minutes late**.\n\n"
    "- **Prediction**: one flight with the form, or many flights with a CSV file\n"
    "- **Past Predictions**: predictions made from this app or by the scheduled job"
)

st.subheader("Service status")
try:
    health = requests.get(f"{API_URL}/health", timeout=5).json()
    col1, col2 = st.columns(2)
    col1.metric("API", "online" if health.get("model_loaded") else "no model")
    col2.metric("Model served", health.get("model_version") or "-")
except requests.RequestException:
    st.error(f"The API is not reachable at {API_URL}. Is the `api` container running?")
