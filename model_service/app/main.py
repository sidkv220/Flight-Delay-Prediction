"""Model service (FastAPI): serves the model and owns the application database.

Endpoints
    GET  /health                 container health check + which model is served
    POST /predict                single or batch prediction, saved to the database
    GET  /past-predictions       prediction history with date / source filters
    POST /reload-model           hot-swap to the current MLflow @champion (Defense 2)
    POST /training-stats         training DAG: save the feature statistics of a run
    POST /training-stats/baseline  training DAG: mark a promoted run as drift baseline
    POST /training-runs          training DAG: save candidate-vs-champion results

Interactive documentation: http://localhost:8000/docs
"""

import hashlib
import json
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, time, timedelta
from typing import Annotated, Literal

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Query, status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from . import database, models, schemas
from .model_loader import model_loader

# Column names / order the scikit-learn pipeline was trained with.
MODEL_COLUMNS = {
    "airline": "AIRLINE",
    "origin_airport": "ORIGIN_AIRPORT",
    "destination_airport": "DESTINATION_AIRPORT",
    "departure_hour": "departure_hour",
    "day_of_week": "DAY_OF_WEEK",
    "distance": "DISTANCE",
}
DELAY_THRESHOLD = 0.5  # probability above which a flight is predicted "Delayed"
HIGH_RISK_THRESHOLD = 0.7
MEDIUM_RISK_THRESHOLD = 0.4

# Reusable dependency / parameter types (declared once, used by every endpoint).
DbSession = Annotated[Session, Depends(database.get_db)]
DayFilter = Annotated[date | None, Query(description="day (inclusive), YYYY-MM-DD")]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Startup: create missing tables and load the model ONCE (not on every request)."""
    models.Base.metadata.create_all(bind=database.engine)
    model_loader.load_model()
    yield


app = FastAPI(title="Flight Delay Prediction API", version="2.1.0", lifespan=lifespan)


def risk_level(probability: float) -> str:
    """Translate a delay probability into Low / Medium / High for the user."""
    if probability > HIGH_RISK_THRESHOLD:
        return "High"
    if probability > MEDIUM_RISK_THRESHOLD:
        return "Medium"
    return "Low"


def to_model_frame(features: list[schemas.FlightFeatures]) -> pd.DataFrame:
    """Rename API fields to the exact column names and order the trained pipeline expects."""
    frame = pd.DataFrame([f.model_dump() for f in features])
    return frame.rename(columns=MODEL_COLUMNS)[list(MODEL_COLUMNS.values())]


@app.get("/health", response_model=schemas.HealthResponse)
def health():
    """Liveness check used by Docker; also tells which model is served."""
    pipeline, version, source = model_loader.snapshot()
    if pipeline is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Model is not loaded")
    return schemas.HealthResponse(
        status="healthy", model_loaded=True, model_version=version, model_source=source
    )


@app.post("/predict", response_model=schemas.PredictionResponse)
def predict(request: schemas.PredictionRequest, db: DbSession):
    """Predict one or many flights and save every prediction in one transaction."""
    payload_hash = hashlib.sha256(
        request.model_dump_json(exclude={"request_id"}).encode()
    ).hexdigest()
    cached = cached_prediction(db, request.request_id, payload_hash)
    if cached is not None:
        return cached
    pipeline, version, _ = model_loader.snapshot()
    if pipeline is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Model is not loaded")

    try:
        probabilities = pipeline.predict_proba(to_model_frame(request.features))[:, 1]
    except Exception as exc:  # noqa: BLE001 - report model errors as a clean 500
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR, f"Prediction failed: {exc}"
        ) from exc

    items, rows = [], []
    for features, raw_probability in zip(request.features, probabilities, strict=True):
        probability = float(raw_probability)
        item = schemas.PredictionItem(
            **features.model_dump(),
            prediction="Delayed" if probability > DELAY_THRESHOLD else "On Time",
            probability=probability,
            risk_level=risk_level(probability),
        )
        items.append(item)
        rows.append(
            models.Prediction(
                **features.model_dump(),
                prediction_label=item.prediction,
                probability=probability,
                risk_level=item.risk_level,
                model_version=version,
                source=request.source,
            )
        )

    response = schemas.PredictionResponse(
        model_version=version, count=len(items), predictions=items
    )
    try:
        db.add_all(rows)
        if request.request_id:
            db.add(
                models.PredictionBatch(
                    request_id=request.request_id,
                    payload_hash=payload_hash,
                    response_json=response.model_dump_json(),
                )
            )
        db.commit()  # one transaction for the whole batch
    except IntegrityError:
        db.rollback()
        cached = cached_prediction(db, request.request_id, payload_hash)
        if cached is None:
            raise
        return cached
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR, "Saving predictions failed"
        ) from exc
    return response


def cached_prediction(db: Session, request_id: str | None, payload_hash: str):
    """Return a committed retry response; disallow key reuse with different inputs."""
    if request_id is None:
        return None
    batch = db.get(models.PredictionBatch, request_id)
    if batch is None:
        return None
    if batch.payload_hash != payload_hash:
        raise HTTPException(status.HTTP_409_CONFLICT, "Request ID reused for different inputs")
    return schemas.PredictionResponse.model_validate_json(batch.response_json)


@app.get("/past-predictions", response_model=list[schemas.PastPrediction])
def past_predictions(
    db: DbSession,
    start_date: DayFilter = None,
    end_date: DayFilter = None,
    source: Literal["all", "webapp", "scheduled"] = "all",
    limit: Annotated[int, Query(ge=1, le=10_000)] = 500,
):
    """Prediction history, newest first, filtered by day range and source."""
    if start_date and end_date and start_date > end_date:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "start_date must be before end_date")

    query = db.query(models.Prediction)
    if source != "all":
        query = query.filter(models.Prediction.source == source)
    if start_date:
        start = datetime.combine(start_date, time.min, tzinfo=UTC)
        query = query.filter(models.Prediction.created_at >= start)
    if end_date:
        end = datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=UTC)
        query = query.filter(models.Prediction.created_at < end)
    return query.order_by(models.Prediction.created_at.desc()).limit(limit).all()


@app.post("/reload-model", response_model=schemas.ReloadModelResponse)
def reload_model():
    """Load the current ``models:/<name>@champion`` without restarting the container.

    If MLflow cannot provide the champion, the model already in memory keeps
    serving and the endpoint answers 503.
    """
    try:
        model_loader.reload_model()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, f"Could not load the champion model: {exc}"
        ) from exc
    return schemas.ReloadModelResponse(
        status="reloaded",
        model_version=model_loader.model_version,
        model_source=model_loader.source,
    )


# Defense 2 — written by the training DAG
@app.post("/training-stats", response_model=schemas.TrainingStatsSaved, status_code=201)
def save_training_stats(payload: schemas.TrainingStatsRequest, db: DbSession):
    """Store the feature statistics of a training run (not yet a baseline)."""
    rows = []
    for feature in payload.features:
        values = feature.model_dump()
        distribution = values.pop("distribution")
        rows.append(
            models.TrainingStats(
                training_run_id=payload.training_run_id,
                model_name=payload.model_name,
                model_version=payload.model_version,
                distribution=json.dumps(distribution) if distribution else None,
                is_baseline=False,
                **values,
            )
        )
    db.query(models.TrainingStats).filter(
        models.TrainingStats.training_run_id == payload.training_run_id
    ).delete()  # idempotent when a task is retried
    db.add_all(rows)
    db.commit()
    return schemas.TrainingStatsSaved(
        training_run_id=payload.training_run_id, rows_saved=len(rows)
    )


@app.post("/training-stats/baseline", response_model=schemas.BaselineResponse)
def set_baseline(payload: schemas.BaselineRequest, db: DbSession):
    """Make the statistics of a PROMOTED run the only drift baseline."""
    run_rows = db.query(models.TrainingStats).filter(
        models.TrainingStats.training_run_id == payload.training_run_id
    )
    if run_rows.count() == 0:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, f"No statistics for run {payload.training_run_id}"
        )
    db.query(models.TrainingStats).filter(models.TrainingStats.is_baseline.is_(True)).update(
        {"is_baseline": False}, synchronize_session=False
    )
    updated = run_rows.update({"is_baseline": True}, synchronize_session=False)
    db.commit()
    return schemas.BaselineResponse(training_run_id=payload.training_run_id, baseline_rows=updated)


@app.post("/training-runs", response_model=schemas.TrainingRunSaved, status_code=201)
def save_training_run(payload: schemas.TrainingRunRequest, db: DbSession):
    """Store the candidate-vs-champion result of one training run."""
    row = (
        db.query(models.TrainingRun)
        .filter_by(training_run_id=payload.training_run_id)
        .one_or_none()
    )
    if row is None:
        row = models.TrainingRun(**payload.model_dump())
        db.add(row)
    db.commit()
    db.refresh(row)
    return schemas.TrainingRunSaved(
        id=row.id, training_run_id=row.training_run_id, promoted=row.promoted
    )
