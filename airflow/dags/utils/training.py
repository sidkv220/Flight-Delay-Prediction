"""Training logic shared by the training DAG and scripts/preprocess_and_train.py.

Pure Python (no Airflow, no MLflow) so it is fully covered by tests/test_training.py.
scikit-learn is imported inside the functions to keep Airflow's DAG parsing fast.

Model contract — identical in the API, the training DAG and the training script:
    features : AIRLINE, ORIGIN_AIRPORT, DESTINATION_AIRPORT, departure_hour, DAY_OF_WEEK, DISTANCE
    target   : delayed = 1 when DEPARTURE_DELAY > 15 minutes
    pipeline : OrdinalEncoder (3 categorical columns) -> RandomForestClassifier
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import numpy as np
import pandas as pd

from utils.dataset import CATEGORICAL_COLUMNS, DELAY_THRESHOLD_MINUTES, RAW_COLUMNS, departure_hour

FEATURES = CATEGORICAL_COLUMNS + ["departure_hour", "DAY_OF_WEEK", "DISTANCE"]
TARGET = "delayed"

PRIMARY_METRIC = "f1"
MODEL_PARAMS = {
    "n_estimators": 50,
    "max_depth": 12,
    "min_samples_leaf": 5,
    "class_weight": "balanced_subsample",
    "random_state": 42,
}


# Data
def build_frame(raw: pd.DataFrame) -> pd.DataFrame:
    """Raw flight rows -> features + label. Rows that cannot be used are dropped."""
    missing = [c for c in RAW_COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    df = raw[RAW_COLUMNS].copy()
    for col in CATEGORICAL_COLUMNS:
        df[col] = df[col].astype("string").str.strip().str.upper()
    for col in ["DAY_OF_WEEK", "DISTANCE", "DEPARTURE_DELAY"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["departure_hour"] = departure_hour(df["SCHEDULED_DEPARTURE"])
    df = df.dropna(subset=FEATURES + ["DEPARTURE_DELAY"])
    df = df.astype({"departure_hour": int, "DAY_OF_WEEK": int, "DISTANCE": float})
    for col in CATEGORICAL_COLUMNS:
        df[col] = df[col].astype(str)
    df[TARGET] = (df["DEPARTURE_DELAY"] > DELAY_THRESHOLD_MINUTES).astype(int)
    return df[FEATURES + [TARGET]].reset_index(drop=True)


def feature_keys(frame: pd.DataFrame) -> pd.Series:
    """Stable fingerprints of inference features, ignoring labels and file names.

    Identical inputs are deliberately grouped even if they describe different real
    flights. This conservative policy prevents a resampled record leaking into holdout.
    """
    import hashlib
    import json

    normalized = frame[FEATURES].copy()
    for col in FEATURES[len(CATEGORICAL_COLUMNS) :]:
        normalized[col] = normalized[col].astype(float)
    return pd.Series(
        [
            hashlib.sha256(json.dumps(row, separators=(",", ":")).encode()).hexdigest()
            for row in normalized.itertuples(index=False, name=None)
        ],
        index=frame.index,
    )


def assemble_training_data(
    history: pd.DataFrame, new: pd.DataFrame, test: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Combine training data and reject any overlap with the immutable holdout."""
    train = pd.concat([history, new], ignore_index=True).drop_duplicates()
    if train.empty or test.empty:
        raise ValueError("Training and holdout datasets must both contain rows")
    if set(feature_keys(train)) & set(feature_keys(test)):
        raise ValueError("Holdout features found in training data; recreate isolated partitions")
    return train.reset_index(drop=True), test.reset_index(drop=True)


def build_pipeline():
    """Return the untrained model pipeline (same architecture as models/model.pkl)."""
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OrdinalEncoder

    preprocessor = ColumnTransformer(
        [
            (
                "cat",
                OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1),
                CATEGORICAL_COLUMNS,
            )
        ],
        remainder="passthrough",
    )
    return Pipeline(
        [
            ("preprocessor", preprocessor),
            ("classifier", RandomForestClassifier(n_jobs=1, **MODEL_PARAMS)),
        ]
    )


def inference_time_ms(
    model, features: pd.DataFrame, batch_size: int = 100, repeats: int = 5
) -> float:
    """Median time (ms) to predict a batch of ``batch_size`` rows."""
    batch = features.sample(n=batch_size, replace=len(features) < batch_size, random_state=0)
    model.predict(batch)  # warm-up
    timings = []
    for _ in range(repeats):
        start = time.perf_counter()
        model.predict(batch)
        timings.append((time.perf_counter() - start) * 1000)
    return float(np.median(timings))


# Promotion decision
@dataclass
class PromotionDecision:
    """Result of the promotion rule: promote or not, and the human-readable reason."""

    promote: bool
    reason: str


def decide_promotion(
    candidate_score: float,
    champion_score: float | None,
    candidate_inference_ms: float,
    max_inference_ms: float,
    metric_name: str = "accuracy",
) -> PromotionDecision:
    """Require score >= champion (when present) and inference time < threshold."""
    problems = []
    if candidate_inference_ms >= max_inference_ms:
        problems.append(
            f"inference time {candidate_inference_ms:.1f} ms is not below "
            f"the {max_inference_ms:g} ms threshold"
        )
    if champion_score is not None and candidate_score < champion_score:
        problems.append(
            f"{metric_name} {candidate_score:.4f} is lower than the champion's "
            f"{champion_score:.4f}"
        )
    if problems:
        return PromotionDecision(False, "; ".join(problems))
    if champion_score is None:
        return PromotionDecision(
            True,
            "no champion yet (first training run) and inference "
            f"{candidate_inference_ms:.1f} ms < {max_inference_ms:g} ms",
        )
    return PromotionDecision(
        True,
        f"{metric_name} {candidate_score:.4f} >= champion {champion_score:.4f} "
        f"and inference {candidate_inference_ms:.1f} ms < {max_inference_ms:g} ms",
    )


# Drift baseline
def compute_feature_stats(df: pd.DataFrame, top_categories: int = 30) -> list[dict]:
    """Statistics of every feature of the training data (drift baseline).

    The label ``delayed`` is included as well (its mean is the training delay rate),
    so the dashboard can compare the predictions with it.
    """
    stats = []
    for name in FEATURES + ([TARGET] if TARGET in df.columns else []):
        series = df[name]
        if name in CATEGORICAL_COLUMNS:
            shares = series.astype(str).value_counts(normalize=True)
            stats.append(
                {
                    "feature_name": name,
                    "kind": "categorical",
                    "top_value": str(shares.index[0]),
                    "top_freq": float(shares.iloc[0]),
                    "distribution": {
                        str(k): round(float(v), 6) for k, v in shares.head(top_categories).items()
                    },
                    "row_count": int(len(series)),
                }
            )
        else:
            values = pd.to_numeric(series, errors="coerce").dropna()
            stats.append(
                {
                    "feature_name": name,
                    "kind": "numerical",
                    "mean": float(values.mean()),
                    "std": float(values.std(ddof=0)),
                    "feat_min": float(values.min()),
                    "feat_max": float(values.max()),
                    "p25": float(values.quantile(0.25)),
                    "p50": float(values.quantile(0.50)),
                    "p75": float(values.quantile(0.75)),
                    "row_count": int(len(values)),
                }
            )
    return stats


def standardized_mean_shift(
    serving_mean: float, baseline_mean: float, baseline_std: float
) -> float:
    """Return |serving mean - baseline mean| in baseline standard deviations (drift score)."""
    return abs(serving_mean - baseline_mean) / (baseline_std if baseline_std > 0 else 1.0)
