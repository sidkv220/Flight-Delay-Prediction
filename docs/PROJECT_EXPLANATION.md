# Code map

| Location | Responsibility |
|---|---|
| model_service/app/schemas.py | Boundary validation and response contracts |
| model_service/app/main.py | HTTP endpoints, persistence and batch replay |
| model_service/app/model_loader.py | Load candidate artifacts and atomically publish serving state |
| model_service/app/models.py | PostgreSQL ORM tables |
| airflow/dags/utils/dataset.py | Raw columns and HHMM feature derivation |
| airflow/dags/utils/validation.py | GX suite, checkpoint, error/result extraction and Data Docs |
| airflow/dags/utils/data_io.py | Atomic CSV writes and payload conversion |
| airflow/dags/utils/training.py | Pipeline, feature fingerprints, holdout guard and statistics |
| airflow/dags/utils/alerts.py | Teams payloads and transport outcome |
| airflow/dags/*_dag.py | Task orchestration, scheduling and dependencies |
| scripts/prepare_dataset.py | One-time disjoint base/holdout/stream preparation |
| scripts/preprocess_and_train.py | Startup model training from base data only |
| scripts/check_stack.py | Live acceptance checks from the demonstration computer |
| grafana/provisioning | Data source, dashboards, alert computation and routing |
| webapp | User interface; all data access goes through the API |

Start with README, then the manual test guide. Keep domain behavior out of DAG
wiring where possible. Use early returns for absent data/error boundaries. Constants
name thresholds that have operational meaning; do not build abstractions solely to
reduce the number of lines. Independent service containers keep small boundary
contracts locally; shared DAG/script algorithms have one implementation.
