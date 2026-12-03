"""Loads the model served by the API.

Two sources, tried in this order:

1. MLflow model registry (Defense 2): ``models:/<MLFLOW_MODEL_NAME>@<MLFLOW_MODEL_ALIAS>``.
   ``/reload-model`` re-resolves the alias, so after the training DAG promotes a
   new champion the API serves it without restarting the container.
2. Local file (Defense 1): ``MODEL_PATH`` (``models/model.pkl``). Used at startup
   when the registry has no champion yet (before the first training run).

MLflow is imported inside ``_load_from_registry`` so that the unit tests (which do not
install MLflow) can import this module.
"""

import hashlib
import os
from pathlib import Path
from threading import RLock

import joblib


class ModelLoader:
    """Holds the model currently served and knows how to (re)load it."""

    def __init__(self):
        """Start empty; ``load_model`` is called by the API lifespan at startup."""
        self._lock = RLock()
        self.pipeline = None  # object exposing predict_proba
        self.model_version = None  # stored with every prediction
        self.source = None  # "mlflow" | "file"

    def snapshot(self):
        """Read the model and its provenance as one consistent state."""
        with self._lock:
            return self.pipeline, self.model_version, self.source

    def _swap(self, pipeline, version, source):
        """Publish a fully loaded model; failures before this point keep the old state."""
        with self._lock:
            self.pipeline, self.model_version, self.source = pipeline, version, source

    @staticmethod
    def _settings():
        """(tracking URI, registered model name, alias) from the environment."""
        return (
            os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"),
            os.getenv("MLFLOW_MODEL_NAME", "FlightDelayModel"),
            os.getenv("MLFLOW_MODEL_ALIAS", "champion"),
        )

    def _load_from_registry(self):
        """Load the version currently pointed to by the alias (raises if there is none)."""
        import mlflow
        from mlflow import MlflowClient

        tracking_uri, name, alias = self._settings()
        mlflow.set_tracking_uri(tracking_uri)
        version = MlflowClient(tracking_uri=tracking_uri).get_model_version_by_alias(name, alias)
        # sklearn flavour -> the original Pipeline, which has predict_proba
        pipeline = mlflow.sklearn.load_model(f"models:/{name}/{version.version}")
        self._swap(pipeline, f"{name}:v{version.version}@{alias}", "mlflow")
        print(f"[model_loader] serving {self.model_version} from MLflow")

    def _load_from_file(self):
        """Load the Defense 1 model file (``MODEL_PATH``)."""
        path = Path(os.getenv("MODEL_PATH", "models/model.pkl"))
        if not path.is_file():
            raise FileNotFoundError(f"Model file not found: {path}")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()[:12]
        self._swap(joblib.load(path), f"file:{path.name}:{digest}", "file")
        print(f"[model_loader] serving local file {path}")

    def load_model(self):
        """Startup: MLflow champion if there is one, otherwise the local file."""
        try:
            self._load_from_registry()
        except Exception as exc:  # noqa: BLE001 - fallback is intended
            print(f"[model_loader] no champion in MLflow ({exc}); using the local file")
            self._load_from_file()

    def reload_model(self):
        """/reload-model: champion from MLflow only. On failure the current model stays."""
        self._load_from_registry()


model_loader = ModelLoader()
