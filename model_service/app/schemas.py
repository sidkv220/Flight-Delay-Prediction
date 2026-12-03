"""Pydantic (v2) request and response models of the API."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

PredictionSource = Literal["webapp", "scheduled"]
AIRLINES = frozenset(
    {"AA", "AS", "B6", "DL", "EV", "F9", "HA", "MQ", "NK", "OO", "UA", "US", "VX", "WN"}
)


# Predictions
class FlightFeatures(BaseModel):
    """The six features the model uses."""

    model_config = ConfigDict(allow_inf_nan=False)

    airline: str = Field(..., pattern=r"^[A-Z0-9]{2}$", examples=["AA"])
    origin_airport: str = Field(..., pattern=r"^[A-Z]{3}$", examples=["JFK"])
    destination_airport: str = Field(..., pattern=r"^[A-Z]{3}$", examples=["LAX"])
    departure_hour: int = Field(..., ge=0, le=23, examples=[8])
    day_of_week: int = Field(
        ..., ge=1, le=7, description="1 = Monday ... 7 = Sunday", examples=[3]
    )
    distance: float = Field(..., gt=0, le=5000, description="miles", examples=[2475])

    @field_validator("airline", "origin_airport", "destination_airport", mode="before")
    @classmethod
    def _upper(cls, value: str) -> str:
        return value.strip().upper() if isinstance(value, str) else value

    @model_validator(mode="after")
    def distinct_airports(self):
        """A flight must have different origin and destination airports."""
        if self.airline not in AIRLINES:
            raise ValueError("Unknown airline code")
        if self.origin_airport == self.destination_airport:
            raise ValueError("Origin and destination must differ")
        return self


class PredictionRequest(BaseModel):
    """Body of POST /predict: 1 to 10 000 flights and who asked (webapp / scheduled job)."""

    features: list[FlightFeatures] = Field(..., min_length=1, max_length=10_000)
    source: PredictionSource = "webapp"
    request_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")


class PredictionItem(FlightFeatures):
    """Features + model output for one flight."""

    prediction: Literal["Delayed", "On Time"]
    probability: float = Field(..., ge=0, le=1, description="probability of a delay > 15 min")
    risk_level: Literal["Low", "Medium", "High"]


class PredictionResponse(BaseModel):
    """Answer of POST /predict: model version used and one item per flight."""

    model_config = ConfigDict(protected_namespaces=())

    model_version: str
    count: int
    predictions: list[PredictionItem]


class PastPrediction(BaseModel):
    """One saved prediction, as returned by GET /past-predictions."""

    model_config = ConfigDict(from_attributes=True, protected_namespaces=())

    id: int
    created_at: datetime
    source: str
    airline: str
    origin_airport: str
    destination_airport: str
    departure_hour: int
    day_of_week: int
    distance: float
    prediction_label: str
    probability: float
    risk_level: str
    model_version: str


# Model management
class HealthResponse(BaseModel):
    """Answer of GET /health (also used by the Docker health check)."""

    model_config = ConfigDict(protected_namespaces=())

    status: Literal["healthy"]
    model_loaded: bool
    model_version: str | None = None
    model_source: str | None = None


class ReloadModelResponse(BaseModel):
    """Answer of POST /reload-model: the model now served."""

    model_config = ConfigDict(protected_namespaces=())

    status: str
    model_version: str
    model_source: str


# Training statistics (drift baseline) and training runs — Defense 2
class FeatureStats(BaseModel):
    """Training statistics of one feature (numerical: moments; categorical: distribution)."""

    feature_name: str
    kind: Literal["numerical", "categorical"]
    mean: float | None = None
    std: float | None = None
    feat_min: float | None = None
    feat_max: float | None = None
    p25: float | None = None
    p50: float | None = None
    p75: float | None = None
    top_value: str | None = None
    top_freq: float | None = None
    distribution: dict[str, float] | None = None
    row_count: int | None = None


class TrainingStatsRequest(BaseModel):
    """Body of POST /training-stats: the statistics of every feature of one run."""

    model_config = ConfigDict(protected_namespaces=())

    training_run_id: str
    model_name: str
    model_version: str | None = None
    features: list[FeatureStats] = Field(..., min_length=1)


class TrainingStatsSaved(BaseModel):
    """Answer of POST /training-stats."""

    training_run_id: str
    rows_saved: int


class BaselineRequest(BaseModel):
    """Body of POST /training-stats/baseline: the promoted run."""

    training_run_id: str


class BaselineResponse(BaseModel):
    """Answer of POST /training-stats/baseline."""

    training_run_id: str
    baseline_rows: int


class TrainingRunRequest(BaseModel):
    """Body of POST /training-runs: candidate vs champion and the decision."""

    training_run_id: str
    candidate_version: str | None = None
    champion_version: str | None = None
    primary_metric: str = "accuracy"
    candidate_score: float | None = None
    champion_score: float | None = None
    candidate_accuracy: float | None = None
    champion_accuracy: float | None = None
    candidate_inference_ms: float | None = None
    inference_threshold_ms: float | None = None
    training_rows: int | None = None
    test_rows: int | None = None
    promoted: bool
    reason: str


class TrainingRunSaved(BaseModel):
    """Answer of POST /training-runs."""

    id: int
    training_run_id: str
    promoted: bool
