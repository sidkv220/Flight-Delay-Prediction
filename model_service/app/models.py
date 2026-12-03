"""SQLAlchemy ORM tables of the application database.

    predictions      every prediction (webapp + scheduled job), one typed column per feature
    ingestion_stats  one row per file validated by the ingestion DAG (data-quality dashboard)
    training_stats   feature statistics of each training run; the promoted model's
                     rows (is_baseline = TRUE) are the drift baseline
    training_runs    one row per training run: candidate vs champion and the decision

The API creates all tables at startup (``Base.metadata.create_all``). The Airflow
ingestion DAG only INSERTs into ``ingestion_stats`` through a PostgresHook.
"""

from sqlalchemy import Boolean, Column, DateTime, Float, Index, Integer, String, Text
from sqlalchemy.sql import func

from .database import Base


class PredictionBatch(Base):
    """Committed response for an idempotent scheduled batch retry."""

    __tablename__ = "prediction_batches"
    request_id = Column(String(64), primary_key=True)
    payload_hash = Column(String(64), nullable=False)
    response_json = Column(Text, nullable=False)


class Prediction(Base):
    """One prediction: the 6 features used, the model output, version and source."""

    __tablename__ = "predictions"

    id = Column(Integer, primary_key=True)
    # features used for the prediction (typed columns -> simple Grafana drift queries)
    airline = Column(String(8), nullable=False)
    origin_airport = Column(String(8), nullable=False)
    destination_airport = Column(String(8), nullable=False)
    departure_hour = Column(Integer, nullable=False)
    day_of_week = Column(Integer, nullable=False)
    distance = Column(Float, nullable=False)
    # model output
    prediction_label = Column(String(16), nullable=False)  # "Delayed" | "On Time"
    probability = Column(Float, nullable=False)  # P(delayed)
    risk_level = Column(String(8), nullable=False)  # Low | Medium | High
    model_version = Column(String(128), nullable=False)  # e.g. FlightDelayModel:v3@champion
    source = Column(String(16), nullable=False)  # "webapp" | "scheduled"
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (Index("ix_predictions_created_source", "created_at", "source"),)


class IngestionStats(Base):
    """Summary statistics of one ingested file (never the raw rows)."""

    __tablename__ = "ingestion_stats"

    id = Column(Integer, primary_key=True)
    file_name = Column(String(255), nullable=False, unique=True)
    total_rows = Column(Integer, nullable=False)
    valid_rows = Column(Integer, nullable=False)
    invalid_rows = Column(Integer, nullable=False)
    invalid_pct = Column(Float, nullable=False)
    criticality = Column(String(8), nullable=False)  # none | low | medium | high
    # number of failing values per error category (one column each -> easy SQL)
    completeness_errors = Column(Integer, nullable=False, default=0)
    validity_errors = Column(Integer, nullable=False, default=0)
    consistency_errors = Column(Integer, nullable=False, default=0)
    schema_errors = Column(Integer, nullable=False, default=0)
    type_errors = Column(Integer, nullable=False, default=0)
    error_breakdown = Column(Text, nullable=True)  # JSON {error_type: count}
    report_url = Column(Text, nullable=True)  # Data Docs page of this run
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False, index=True
    )


class TrainingStats(Base):
    """Statistics of ONE feature for ONE training run.

    numerical   -> mean, std, min, max, quartiles
    categorical -> distribution (JSON {category: share}) + most frequent value
    """

    __tablename__ = "training_stats"

    id = Column(Integer, primary_key=True)
    training_run_id = Column(String(255), nullable=False, index=True)
    model_name = Column(String(128), nullable=False)
    model_version = Column(String(32), nullable=True)
    feature_name = Column(String(64), nullable=False)
    kind = Column(String(16), nullable=False)  # numerical | categorical
    mean = Column(Float)
    std = Column(Float)
    feat_min = Column(Float)
    feat_max = Column(Float)
    p25 = Column(Float)
    p50 = Column(Float)
    p75 = Column(Float)
    top_value = Column(String(64))
    top_freq = Column(Float)
    distribution = Column(Text)
    row_count = Column(Integer)
    is_baseline = Column(Boolean, nullable=False, default=False, index=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class TrainingRun(Base):
    """One row per training DAG run that reached the evaluation step."""

    __tablename__ = "training_runs"

    id = Column(Integer, primary_key=True)
    training_run_id = Column(String(255), nullable=False, unique=True)
    candidate_version = Column(String(32))
    champion_version = Column(String(32))
    primary_metric = Column(String(32), nullable=False, default="accuracy")
    candidate_score = Column(Float)
    champion_score = Column(Float)
    candidate_accuracy = Column(Float)
    champion_accuracy = Column(Float)
    candidate_inference_ms = Column(Float)
    inference_threshold_ms = Column(Float)
    training_rows = Column(Integer)
    test_rows = Column(Integer)
    promoted = Column(Boolean, nullable=False, default=False)
    reason = Column(Text)
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False, index=True
    )
