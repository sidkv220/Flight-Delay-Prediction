# Flight delay prediction — DSP 1 and DSP 2

Team: Navya, Siddharth and Aditya. Python 3.12, Airflow 3.0.3, FastAPI,
Streamlit, PostgreSQL, GX Core, MLflow, Grafana and nginx.

A six-feature classifier estimates departure delays greater than 15 minutes.
The purpose is a reproducible MLOps workflow; the included model is a modest
baseline, not a validated airline operational decision system.

## Start the supplied example

The archive includes a freshly trained startup model, isolated base/test/stream
partitions from a deterministic 50,000-row sample of the supplied dataset, and
five demo fixtures. No Teams secrets are included.

```bash
python scripts/setup_env.py
# Edit .env: set BOTH Teams webhook URLs.
# The script creates random URL-safe credentials without printing them.
# Linux: set AIRFLOW_UID to the output of id -u.
docker compose up --build -d
docker compose ps
python scripts/check_stack.py
```

The small prepared example CSVs and startup model are explicitly allowed by
.gitignore, so they can be committed with your repository. Keep the full flights.csv,
secrets and live pipeline outputs out of Git. Rebuilding from the full dataset is optional.

Docker Engine with Compose v2 or Docker Desktop and at least 8 GB of Docker RAM
are needed. Setup from a new directory; the previous version's database schema
is different. Keep a backup of existing volumes if you need their history.
Do not reset volumes just to clear good/bad demo files.

| Service | Address |
|---|---|
| Streamlit | http://localhost:8501 |
| FastAPI / Swagger | http://localhost:8000/docs |
| Airflow | http://localhost:8080 |
| MLflow | http://localhost:5000 |
| Grafana | http://localhost:3000 |
| GX Data Docs | http://localhost:8085 |

Airflow and Grafana credentials are in `.env`. Internal components communicate
using Compose service names. One PostgreSQL server hosts app, Airflow and MLflow
databases. Database/model/dashboard state uses persistent volumes.

## Recreate data and the startup model

For a fresh dataset preparation, choose new output/training directories or remove
only your deliberately selected old preparation files first. The preparation
script refuses to overwrite partitions. Never mix partitions from unrelated runs.

```bash
python -m venv .venv
source .venv/bin/activate
# Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python scripts/prepare_dataset.py data/raw/flights.csv data/raw/flights_clean.csv --sample 50000
python scripts/preprocess_and_train.py data/training/base_train.csv models/model.pkl
python scripts/make_demo_files.py data/raw/flights_clean.csv data/demo_files
python scripts/generate_ingestion_files.py data/raw/flights_clean.csv --count 30 --interval 0
```

`flights_clean.csv` is the **stream partition**, not the complete cleaned source.
All error injection, splitting, demo and continuous generation must use this
stream file. `data/training/base_train.csv` bootstraps training; `test_set.csv`
is the fixed evaluation set. Never feed either into ingestion. Feature-group
fingerprints make the three partitions disjoint, even for resampled flights.
The manifest records partition checksums. The startup model is trained from base
only; its metadata records its source and model checksums and evaluation metrics.

The supplied sample comes from the first 300,000 source rows; its performance is
not a claim about the full year's flight population. The startup model uses class-weighted trees to address imbalance. Its internal
base evaluation records F1 0.400, recall 0.455, precision 0.357, accuracy 0.685 and
ROC-AUC 0.664. Majority-class accuracy is 0.769, illustrating why accuracy alone is
misleading here. F1 is the declared promotion metric; the immutable lifecycle
holdout is not used for hyperparameter selection. This remains a modest teaching model.

## Pipeline behavior

- Ingestion runs every minute: one random file -> GX validation -> parallel stats,
  Teams notification and valid/invalid file split. Each generated input has ten rows.
- The GX suite drives row indices, error categories, criticality and Data Docs.
  A failed expectation execution/report build cannot silently produce accepted data.
- Prediction runs every two minutes and selects whole pending files up to 10,000
  rows, then sends one batch API request. Remaining files wait for the next cycle. Its retry ID
  returns a committed response without inserting duplicate predictions. Files remain
  in good_data until successful training promotion.
- Training runs every six hours, requiring 200 distinct new usable rows from files
  already predicted by the scheduled job. It trains on base/history/new records and
  rejects overlap with the immutable holdout. Candidate and champion use that same
  holdout. F1 must match/exceed champion and 100-row inference must be <200 ms.
- Promotion sets the MLflow `champion` alias and active baseline. API reload and
  archive run in parallel. Reload checks the version actually served. Files are
  eligible for training only after prediction, preventing archive/prediction races.
- Optional drift gating requires a baseline, at least 20 recent current-champion
  predictions and numerical drift plus the data gate. Bootstrap the first champion
  with TRAIN_REQUIRE_DRIFT=false; enable it afterward if demonstrating the bonus.
- Two Grafana dashboards provide 5 quality and 9 ML panels; five alerts route to
  the two Teams channels. Baseline panels use current-champion predictions, avoiding
  reassignment of old versions to a new baseline. Version-history panels retain history.
- Missing/failed Teams delivery makes the notification task visibly fail and retry.
  A running DAG is not evidence that its message reached a channel.

## Quality checks

```bash
ruff check .
ruff format --check .
flake8 .
pytest -q
```

Ruff checks E/F/W, import ordering, Python upgrades, bugbear, simplification and
comprehensions; Flake8 independently checks formatting/static errors. Line length
is 99, consistently configured. No blanket file-level lint suppressions are used.
Dockerfiles also run `pip check`; container builds still need verification locally.
The Docker project name is flight-delay-final, isolating older project volumes.

For the HTTP integration check on Linux/CI, use separate Python 3.12 environments:

```bash
python -m venv .venv-integration
.venv-integration/bin/python -m pip install apache-airflow==3.0.3 -r airflow/requirements.txt --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.0.3/constraints-3.12.txt
.venv-integration/bin/python -m pip install -r requirements-integration.txt
python -m venv .venv-api
.venv-api/bin/python -m pip install -r model_service/requirements.txt
.venv-integration/bin/python scripts/verify_lifecycle.py --api-python .venv-api/bin/python
```

This starts real API and MLflow HTTP servers, tests first champion/rejection/reload,
HTTP artifact transfer and 10,010-row backlog draining. Databases are temporary
SQLite; Variables/context are in-memory; notifications go to a local receiver.
It does not replace Docker/PostgreSQL/Grafana/actual Teams acceptance.
Logs and machine-readable results go to integration-results/.

CI runs lint, unit tests and the real HTTP lifecycle check on PRs to develop/main.
CD waits for both verification and lifecycle integration before creating a semantic-version
GitHub Release with notes. Use feature branches, reviewed/squashed PRs into develop,
and a final develop -> main PR; protect both branches to prevent direct pushes.
The archive cannot establish GitHub history or prove a release has run.

See [manual tests](docs/MANUAL_TEST_GUIDE.md),
[requirements coverage](docs/REQUIREMENTS.md),
[team allocation](team/README.md), and [change notes](docs/CHANGES.md).

## Submission

Follow START_HERE.md and docs/SUBMISSION_CHECKLIST.md. The required two-slide PDF
is supplied as docs/DEFENSE_SLIDES_DRAFT.pdf with editable docs/defense_content.json.
Update its live acceptance status and actual contributions before submitting.
To regenerate: install requirements-docs.txt and run scripts/build_defense_slides.py.
