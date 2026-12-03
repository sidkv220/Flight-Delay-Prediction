# Airflow 3.x image for the three DAGs (ingestion, prediction, training).
# Python 3.12 + Airflow 3.0.3, as required by the project brief.
FROM apache/airflow:3.0.3-python3.12

ARG AIRFLOW_VERSION=3.0.3
ARG PYTHON_VERSION=3.12

COPY requirements.txt /requirements.txt

# 1) Airflow providers + light libraries, resolved against the OFFICIAL Airflow
#    constraints file so they can never break the Airflow installation.
RUN pip install --no-cache-dir -r /requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# 2) Great Expectations (GX Core 1.x), MLflow client and scikit-learn.
#    These pin their own dependency trees, so they are installed in a separate
#    layer without the Airflow constraints. The versions are pinned exactly so
#    every teammate builds the same image, and scikit-learn / MLflow match the
#    API container (a model trained here must load there).
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "great-expectations==1.25.0" \
      "mlflow==2.17.2" \
      "scikit-learn==1.6.1" \
      "numpy==1.26.4" "pandas==2.2.3" "pyarrow==17.0.0" \
      "pydantic==2.11.7" "fastapi==0.116.0"

RUN pip check
