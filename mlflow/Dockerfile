# MLflow tracking server + model registry (Defense 2).
# Backend store: the `mlflow` PostgreSQL database. Artifacts: the `mlflow_artifacts`
# volume, served through the server (--serve-artifacts), so the Airflow and API
# containers upload / download models over HTTP and never need a shared folder.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# SQLAlchemy is pinned: MLflow 2.17 cannot start with SQLAlchemy 2.1+
RUN pip install --no-cache-dir "mlflow==2.17.2" "psycopg2-binary==2.9.9" "sqlalchemy==2.0.36"

EXPOSE 5000

RUN pip check
