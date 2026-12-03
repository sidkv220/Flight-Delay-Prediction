# Local acceptance test report

Date: 2026-11-16
Workspace: `D:\flight_dsp2\flight_delay_project`

Fresh evidence only. Credentials and webhook URLs are omitted.

## Status summary

| Check | Status | Evidence / remaining action |
|---|---|---|
| Code quality | PASS | Ruff, format check, Flake8, and 89 tests passed. |
| Live services | PASS | Final `scripts/check_stack.py` ended `ALL CHECKS PASSED`. |
| Five ingestion fixtures | PASS | All-error 0/10 valid; three clean 10/10 valid; mixed 6/10 valid. |
| Replay/idempotency | PASS | Replay created no additional logical fixture record or prediction batch. |
| Scheduled prediction | PASS | 62 scheduled predictions and 7 unique batches at first fresh check; no-data skips logged. |
| Training eligibility | PASS | `local_acceptance_training_20261116` succeeded and skipped at 36/200 rows. |
| Disposable model lifecycle | BLOCKED | Windows MLflow CLI blocker; see lifecycle section. |
| Live model promotion/rejection/archive | BLOCKED | Live data is below the 200-row training gate. |
| Grafana | PASS | All dashboard queries returned HTTP 200; populated data was returned. |
| Automatic Teams alert | BLOCKED | Project alert task completed; awaiting human channel receipt confirmation. |
| Persistence | PASS | 96 predictions before and after PostgreSQL restart; model version unchanged. |
| GitHub CI/CD and Release | NOT TESTED | Workspace is not a Git checkout. |

## Code quality

Commands used: Ruff check, Ruff format check, Flake8, and pytest with an isolated database and temp/cache directories. Observed: Ruff PASS (`All checks passed!`), format PASS (`40 files already formatted`), Flake8 PASS with no output, and pytest PASS (`89 passed, 2 warnings` in 4m34s). Evidence files are under `reports/local-test-evidence/fresh-acceptance-*`. The Ruff access-denied warning concerned generated evidence files; source checks passed.

## Live Docker services

`docker compose config --quiet`, `docker compose up --build -d`, `docker compose ps --all`, and `python scripts/check_stack.py` were run. Final results: API 200 and model loaded; prediction 200; invalid day-of-week rejected with 422; Webapp, MLflow, nginx, Grafana, and PostgreSQL passed; Airflow health was healthy; DAGs loaded were `ingestion_dag`, `prediction_dag`, and `training_dag`; import errors were 0; five alert rules were healthy; both Teams contact points existed; expected database tables existed; final result `ALL CHECKS PASSED`.

## Ingestion and scheduled prediction

Fresh records: `demo_1_all_errors.csv` 10 total/0 valid/10 invalid/high; `demo_2_clean.csv` 10/10/0; `demo_3_clean.csv` 10/10/0; `demo_4_clean.csv` 10/10/0; `demo_5_mixed.csv` 10/6/4/medium. Validation report URLs were stored for error-bearing fixtures and the report collector returned HTTP 200 for checked reports.

An exact clean-fixture replay was queued. No replay raw file was processed, no third logical `demo_2_clean` record appeared, and the prediction batch was not duplicated.

At the first fresh scheduled check, counts were 62 `scheduled` and 22 `webapp` predictions, with 7 prediction batches and 7 distinct request IDs. Airflow logs showed 10-row and 6-row scheduled runs and separate no-new-data task skips.

## Model lifecycle: live stack versus disposable harness

Live command: `docker compose exec -T airflow-scheduler airflow dags trigger training_dag --run-id local_acceptance_training_20261116`. The run state was `success`; `load_data`, `train_model`, `evaluate_candidate`, `save_training_stats`, `notify_rejection`, `archive_data`, `promote_to_champion`, and `notify_api_reload` were all skipped. The actual log says: `Only 36 new rows (need 200): no training`. API health verified the existing model version `file:model.pkl:b56594cc0e2f`.

Disposable command: `python scripts/verify_lifecycle.py --api-python <separate-api-python>`. Actual log: [lifecycle-fresh/mlflow.log](D:/flight_dsp2/flight_delay_project/reports/local-test-evidence/lifecycle-fresh/mlflow.log). It ends with `NotImplementedError: waitress replaces gunicorn on Windows, cannot specify --gunicorn-opts or --workers`. The harness did not start; promotion, rejection, reload-preservation, baseline, and archive assertions are not claimed as passed. The workflow defines separate Python 3.12 `.venv-integration` and `.venv-api` environments; neither exists in this checkout. No further dependency installation was performed after this diagnosis.

## Airflow restart investigation

After a normal full-stack restart, Airflow API workers repeatedly died during startup and health checks briefly failed. Evidence: `docker compose logs --tail=80 airflow-apiserver airflow-scheduler` and container health inspection.

Measured state: `OOMKilled=false`, memory limit `0`, exit code `0`; `docker stats` showed about 1.006 GiB Airflow API, 381 MiB scheduler, and 502 MiB DAG processor against a 3.699 GiB Docker limit. Configured Airflow API worker count was `4`. Logs showed child processes dying and transient scheduler connection refusals, but no OOM or permission exception. One targeted normal restart of only `airflow-apiserver` recovered it; final stack check passed. No config change was justified, so none was made.

## Grafana and Teams

The existing collector [run_checks.py](D:/flight_dsp2/flight_delay_project/reports/local-test-evidence/run_checks.py) was run in `grafana` mode. Evidence: [grafana-queries.json](D:/flight_dsp2/flight_delay_project/reports/local-test-evidence/grafana-queries.json). All dashboard panel query requests returned HTTP 200. Data-quality panels returned non-empty rows including invalid rates up to 100%, error categories, criticality counts, and rolling invalid percentages. Prediction panels returned non-empty prediction-rate/probability data. Drift/baseline panels returned empty data because no training baseline exists yet; this is expected from the blocked training gate.

A real all-error fixture produced a high-severity ingestion event. The Airflow `send_alerts` task completed without exception and the same configured workflow endpoint is used for data-quality and ML alerts. This is separate from a manual webhook test. Final Teams channel receipt requires your confirmation.

## Persistence

Services were restarted normally without deleting volumes or resetting databases. A separate PostgreSQL restart measured 96 predictions before and 96 after; model version remained `file:model.pkl:b56594cc0e2f`; final checker returned `ALL CHECKS PASSED`.

## GitHub

NOT TESTED: `git status` and `git remote -v` reported `not a git repository`, so CI/CD runs and Releases were inaccessible.

## Remaining actions

1. Confirm whether the high-severity alert appeared in the intended Teams channel.
2. To test live promotion/rejection/reload/archive, ingest at least 200 eligible new rows normally, trigger `training_dag`, and record run ID, metrics, champion version, reload response, and archive counts.
3. To run the disposable lifecycle on Windows, use separate Python 3.12 environments matching `.github/workflows/lifecycle.yml`, then adapt the harness MLflow invocation for Windows Waitress or run it in Linux/CI. Do not mix Airflow and API environments.
