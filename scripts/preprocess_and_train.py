"""Train the initial model file models/model.pkl (Defense 1 model, loaded by the API at startup).

Uses exactly the same features, target and pipeline as the Airflow training DAG
(airflow/dags/utils/training.py), so the file model and the MLflow models are comparable.
Train with scikit-learn 1.6.1 (the version pinned in the API and Airflow images).

Usage:
    python scripts/preprocess_and_train.py data/training/base_train.csv models/model.pkl
"""

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

import joblib
import pandas as pd
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split

# The scripts reuse the shared helpers of airflow/dags/utils (one definition only).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from utils.training import (  # noqa: E402
    FEATURES,
    MODEL_PARAMS,
    TARGET,
    build_frame,
    build_pipeline,
)


def main():
    """Train on 80% of the dataset, print the test metrics, save the pipeline."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("dataset", help="clean dataset (scripts/prepare_dataset.py output)")
    parser.add_argument("model_path", nargs="?", default="models/model.pkl")
    args = parser.parse_args()

    df = build_frame(pd.read_csv(args.dataset))
    features_train, features_test, labels_train, labels_test = train_test_split(
        df[FEATURES], df[TARGET], test_size=0.2, random_state=42, stratify=df[TARGET]
    )
    model = build_pipeline().fit(features_train, labels_train)

    probabilities = model.predict_proba(features_test)[:, 1]
    print(f"rows={len(df)} delay rate={df[TARGET].mean():.3f}")
    print(
        f"accuracy={accuracy_score(labels_test, probabilities > 0.5):.4f} "
        f"roc_auc={roc_auc_score(labels_test, probabilities):.4f}"
    )

    os.makedirs(os.path.dirname(args.model_path) or ".", exist_ok=True)
    joblib.dump(model, args.model_path)
    metadata = {
        "source": str(args.dataset),
        "rows": len(df),
        "model_sha256": hashlib.sha256(Path(args.model_path).read_bytes()).hexdigest(),
        "source_sha256": hashlib.sha256(Path(args.dataset).read_bytes()).hexdigest(),
        "sklearn_version": "1.6.1",
        "accuracy": float(accuracy_score(labels_test, probabilities > 0.5)),
        "roc_auc": float(roc_auc_score(labels_test, probabilities)),
        "f1": float(f1_score(labels_test, probabilities > 0.5, zero_division=0)),
        "recall": float(recall_score(labels_test, probabilities > 0.5, zero_division=0)),
        "precision": float(precision_score(labels_test, probabilities > 0.5, zero_division=0)),
        "primary_metric": "f1",
        "model_params": MODEL_PARAMS,
        "reason": "Class weighting chosen from base-data imbalance; no holdout tuning",
        "majority_accuracy": float(labels_test.value_counts(normalize=True).max()),
    }
    Path(args.model_path).with_suffix(".metadata.json").write_text(
        json.dumps(metadata, indent=2) + "\n"
    )
    print(f"model saved to {args.model_path}")


if __name__ == "__main__":
    main()
