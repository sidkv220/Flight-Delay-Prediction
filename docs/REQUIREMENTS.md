# DSP 1 / DSP 2 requirement coverage

Sources: supplied project/0_project_overview.md, 1_project_setup.md,
2_prerequisite.md, 3_defense_1.md, 4_defense_2.md and 5_defense_instructions.md.
The separate house-prices practical PW2 is not the group project Defense 2.

| Requirement | Implementation | Verification |
|---|---|---|
| Tabular/simple model, Python 3.12, Airflow 3.x | Six features; pinned 3.12/3.0.3 images | Source; model rebuilt locally; Docker pending |
| Streamlit single/batch results + features as dataframe | webapp/pages/1_Prediction.py | Source; live browser pending |
| Past predictions with dates/source; API-only access | webapp/pages/2_Past_Predictions.py + API | API SQLite tests; browser pending |
| FastAPI schemas, response models, startup loading, HTTP errors, Depends | model_service/app | Local API tests |
| Persist inputs/prediction/source/version, SQLAlchemy/env URL | models.py, main.py, database.py | Local SQLite; Postgres pending |
| One Postgres instance, separate app/Airflow databases | Compose db + db-init (also MLflow DB) | Config; live pending |
| All services containerized with Compose, volumes, health checks | Dockerfiles, Compose, .env.example | Config; builds pending |
| Configurable injection: five mandatory categories plus 2+ errors | scripts/inject_errors.py | Existing real-GX detection tests |
| N files, exactly 10 rows each | scripts/split_dataset.py | Local tests and supplied fixtures |
| Ingest one random file per minute; delete raw; XCom | ingestion_dag.py | Source; live Airflow pending |
| GX v1 suite, validation definition, checkpoint, Data Docs | utils/validation.py | Real GX local tests and generated reports |
| GX invalid-row indices/statistics; correct high/medium/low | GX metadata and summarise | Boundary/row tests |
| Parallel statistics, alert and good/bad split | Ingestion DAG fan-out | Source; live pending |
| Airflow Connection/PostgresHook | dsp_app_db + env-backed connection | Config; live pending |
| Medium/high alerts only with clickable nginx report | alerts.py, nginx | Transport/card tests, reports generated; real delivery/render pending |
| Predict every 2 min, one batch call, retain good files | prediction_dag.py + idempotent API | API retry tests; schedule pending |
| Whole-run skip wording | Both prediction tasks skip on no data | Platform conflict: Airflow 3 terminal run is success when leaves skip |
| MLflow server, local persisted artifacts, registry aliases | mlflow image/Compose + training DAG | Real HTTP registry/artifact proxy passed; Compose/PostgreSQL pending |
| Scheduled training with enough new good rows | Six-hour schedule, 200 distinct new predicted rows | Direct task-body HTTP lifecycle passed; scheduler pending |
| Log metrics/model, store baseline only for promoted version | training DAG + API stats endpoints | HTTP API/lifecycle passed; deployed scheduler pending |
| Same fair unseen test for candidate/champion | Immutable feature-disjoint test_set.csv + overlap guard | Disjointness/regression tests |
| Candidate >= champion AND inference < threshold; bootstrap | decide_promotion, evaluate_candidate | Boundary tests; live DAG pending |
| Rejection logs comparison and alerts ML channel | evaluation + notify_rejection | Local HTTP notification received; actual Teams pending |
| Hot reload champion; save version per prediction | atomic ModelLoader, API | Real local registry + concurrent inference regression tests |
| Archive after promotion, parallel to reload | Predicted-only training selection; two downstream tasks | Source; live coordination pending |
| Bonus drift AND enough data | Optional gate: baseline, >=20 predictions, drift and new rows | Source; full live bonus pending |
| Two dashboards, >=4 distinct plots each, temporal/color/refresh | 5 quality + 9 ML plots, 30 sec refresh | JSON + SQL syntax; rendering/query results pending |
| Quality covers five error categories | Five category series and detailed errors | Config; live history pending |
| Numeric and categorical drift, 2 input + 2 prediction plots | DISTANCE/AIRLINE and output behavior | Config/SQL syntax; live pending |
| >=2 alerts per dashboard, appropriate Teams routes | 2 DQ + 3 ML rules, two contacts/routes | Config/SQL syntax; live firing and receipt pending |
| PR feature workflow, squash, no direct pushes | Documented develop/main workflow | Actual repo/history/branch protection not supplied |
| CI separate lint/tests on PRs to develop | CI includes Ruff, format, Flake8 and pytest | Local equivalent checks; GitHub run pending |
| CD auto semantic release + notes on main merge | CD checks + gh release workflow | Source; real Release pending |
| README setup, prerequisites, reproducible data/model | README + manifest + metadata | Local data/model build; full laptop run pending |
| Two PDF slides, repo link, main demo, ready backup, 15 min | docs/DEFENSE_GUIDE.md | Team must prepare actual submission/rehearsal |
| Populated historical dashboards, clean good/bad dirs, 5 fixtures | Bundled fixtures + generation instructions | Fixtures locally checked; history/live demo pending |
| Group registration/private repo/instructor collaborator | docs/GITHUB_PUSH_GUIDE.md | External evidence unavailable |
| Group size | User team is 3; overview says 4–5 | Instructor exception cannot be inferred |

No score or “all requirements passed” claim is made. A supported implementation
and local tests do not establish live service behavior or external submissions.

Primary references used for platform details:
- Airflow 3.0.3 run-state behavior: https://airflow.apache.org/docs/apache-airflow/3.0.3/core-concepts/dag-run.html
- GX checkpoint/actions: https://docs.greatexpectations.io/docs/core/trigger_actions_based_on_results/create_a_checkpoint_with_actions/
- Grafana provisioning variable escaping: https://grafana.com/docs/grafana/latest/alerting/set-up/provision-alerting-resources/file-provisioning/
