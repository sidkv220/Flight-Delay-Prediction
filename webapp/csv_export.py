"""CSV export for prediction results."""

import pandas as pd
import streamlit as st


@st.fragment
def download_csv(table: pd.DataFrame, filename: str) -> None:
    """Download results without rerunning the prediction request."""
    st.download_button(
        label="Download results as CSV",
        data=table.to_csv(index=False).encode("utf-8-sig"),
        file_name=filename,
        mime="text/csv",
    )
