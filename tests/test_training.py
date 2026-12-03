"""Training logic: data preparation, fair split, promotion rule, drift statistics."""

import numpy as np
import pandas as pd
import pytest
from utils.training import (
    FEATURES,
    TARGET,
    assemble_training_data,
    build_frame,
    build_pipeline,
    compute_feature_stats,
    decide_promotion,
    inference_time_ms,
    standardized_mean_shift,
)


def raw_flights(n=300, seed=0):
    rng = np.random.default_rng(seed)
    hours = rng.integers(5, 23, n)
    return pd.DataFrame(
        {
            "AIRLINE": rng.choice(["AA", "DL", "NK"], n),
            "ORIGIN_AIRPORT": rng.choice(["JFK", "ATL", "ORD"], n),
            "DESTINATION_AIRPORT": rng.choice(["LAX", "SFO", "DEN"], n),
            "SCHEDULED_DEPARTURE": hours * 100 + 15,
            "DAY_OF_WEEK": rng.integers(1, 8, n),
            "DISTANCE": rng.integers(200, 2500, n),
            "DEPARTURE_DELAY": (hours - 12) * 3 + rng.integers(-15, 30, n),
        }
    )


def test_build_frame_creates_label_and_drops_bad_rows():
    raw = raw_flights(5).astype(object)
    raw.loc[0, "DISTANCE"] = "abc"
    raw.loc[1, "DEPARTURE_DELAY"] = 16
    raw.loc[2, "DEPARTURE_DELAY"] = 15
    df = build_frame(raw)
    assert len(df) == 4 and list(df.columns) == FEATURES + [TARGET]
    assert df.loc[0, TARGET] == 1 and df.loc[1, TARGET] == 0  # > 15 min = delayed
    assert df["departure_hour"].between(0, 23).all()


def test_build_frame_requires_columns():
    with pytest.raises(ValueError):
        build_frame(raw_flights(3).drop(columns=["DISTANCE"]))


def test_holdout_overlap_is_rejected():
    history = build_frame(raw_flights(200, seed=1))
    new = build_frame(raw_flights(100, seed=2))
    with pytest.raises(ValueError, match="Holdout"):
        assemble_training_data(history, new, new.head(20))
    test = build_frame(raw_flights(50, seed=3))
    train, untouched = assemble_training_data(history, new, test)
    assert len(train) == 300 and len(untouched) == 50


@pytest.mark.parametrize(
    "candidate, champion, ms, promote",
    [
        (0.80, 0.80, 20, True),  # matching the champion is enough
        (0.85, 0.80, 20, True),
        (0.79, 0.80, 20, False),  # worse accuracy
        (0.90, 0.80, 250, False),  # too slow
        (0.50, None, 20, True),  # first run: no champion yet
        (0.50, None, 250, False),
    ],
)
def test_promotion_rule(candidate, champion, ms, promote):
    decision = decide_promotion(candidate, champion, ms, max_inference_ms=200)
    assert decision.promote is promote
    assert decision.reason


def test_rejection_reason_lists_every_problem():
    reason = decide_promotion(0.7, 0.8, 300, 200).reason
    assert "inference" in reason and "lower than the champion" in reason


def test_feature_statistics_for_the_drift_baseline():
    df = build_frame(raw_flights())
    stats = {s["feature_name"]: s for s in compute_feature_stats(df)}
    assert set(stats) == set(FEATURES) | {TARGET}
    assert stats["DISTANCE"]["kind"] == "numerical"
    assert stats["DISTANCE"]["mean"] == pytest.approx(df["DISTANCE"].mean())
    assert stats["AIRLINE"]["kind"] == "categorical"
    assert sum(stats["AIRLINE"]["distribution"].values()) == pytest.approx(1.0)
    assert stats[TARGET]["mean"] == pytest.approx(df[TARGET].mean())  # training delay rate


def test_pipeline_trains_predicts_and_is_fast_enough():
    df = build_frame(raw_flights())
    model = build_pipeline().fit(df[FEATURES], df[TARGET])
    unseen = df[FEATURES].head(3).assign(AIRLINE="ZZ")  # unknown category must not crash
    assert model.predict_proba(unseen).shape == (3, 2)
    assert 0 < inference_time_ms(model, df[FEATURES]) < 1000


def test_standardized_mean_shift():
    assert standardized_mean_shift(110, 100, 20) == 0.5
    assert standardized_mean_shift(5, 5, 0) == 0


def test_f1_promotion_reason_names_the_actual_metric():
    decision = decide_promotion(0.4, 0.35, 10, 200, metric_name="f1")
    assert decision.promote and "f1 0.4000" in decision.reason
    assert not decide_promotion(0.3, 0.4, 10, 200, metric_name="f1").promote
