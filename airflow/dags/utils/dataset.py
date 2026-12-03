"""Single definition of the flights data contract.

Imported by the DAG helpers (validation, training, data_io) and by the scripts,
so a column name or a derivation rule is written in exactly one place.
The API and the webapp run in their own containers and keep their own small
copy of the feature names (see model_service/app/main.py and webapp/pages).
"""

import pandas as pd

# Columns of every ingested file (subset of the Kaggle flights.csv).
RAW_COLUMNS = [
    "AIRLINE",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT",
    "SCHEDULED_DEPARTURE",
    "DAY_OF_WEEK",
    "DISTANCE",
    "DEPARTURE_DELAY",
]
CATEGORICAL_COLUMNS = ["AIRLINE", "ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]
NUMERIC_COLUMNS = ["SCHEDULED_DEPARTURE", "DAY_OF_WEEK", "DISTANCE", "DEPARTURE_DELAY"]
AIRPORT_COLUMNS = ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]

# Airlines present in the 2015 US DOT dataset.
AIRLINES = ["AA", "AS", "B6", "DL", "EV", "F9", "HA", "MQ", "NK", "OO", "UA", "US", "VX", "WN"]

# A flight is "delayed" when it leaves more than this many minutes late.
DELAY_THRESHOLD_MINUTES = 15


def departure_hour(scheduled_departure: pd.Series) -> pd.Series:
    """HHMM values (e.g. 1545) -> hour of departure 0-23; invalid values become NaN."""
    hhmm = pd.to_numeric(scheduled_departure, errors="coerce")
    valid = hhmm.between(0, 2359) & hhmm.mod(100).lt(60) & hhmm.mod(1).eq(0)
    return (hhmm // 100).where(valid)
