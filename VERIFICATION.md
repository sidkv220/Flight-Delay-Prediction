# Final verification record

Prepared 15 November 2026. This is evidence of executed checks, not a promised grade.

## Passed

- 89 unit/regression tests, one third-party AnyIO deprecation warning.
- Ruff 0.11.13 checks E/F/W/I/UP/B/SIM/C4, format check, Flake8 7.1.1: clean.
- Streamlit AppTest single/CSV batch/history/offline checks passed against the final
  API and rebuilt startup model (SQLite); no browser layout claim is made.
- Real GX checkpoints/Data Docs, five error categories, invalid type/range/time,
  criticality, row separation, API persistence/filtering/idempotency and model/version
  concurrency regressions are tested locally.
- Three actual Airflow 3.0.3 DAG imports, zero import errors; expected schedules and
  task relationships. Python dependencies installed and checked in isolated environments.
- All 21 dashboard, alert and DAG SQL statements parse as PostgreSQL syntax. Parsing
  does not validate live PostgreSQL semantics or Grafana rendering.
- First-champion and existing-champion defects are repaired: aliases resolve from
  registered-model state and versions become strings before API persistence.
- The new `scripts/verify_lifecycle.py` starts actual MLflow and FastAPI HTTP servers
  against fresh temporary databases. Unmodified task bodies register/log candidates,
  compare the same holdout, promote a first champion, activate its baseline, reload
  through HTTP and download artifacts through the server's artifact proxy.
- Two 300-row scheduled prediction batches pass. A guaranteed latency rejection
  preserves the champion and retains the second run's 30 files.
- A 1,001-file backlog drains as 10,000 then 10 rows, followed by a no-data skip.
  The database contains exactly 10,610 predictions for the entire lifecycle check.
- Promotion and rejection send real HTTP requests to a local webhook receiver;
  exactly two payloads are received. No messages are sent to external Teams accounts.
- Stopping the registry makes reload return 503; model health/version remain intact.
- Exact pytest output and machine-readable lifecycle results are in docs/test-results.txt
  and docs/lifecycle-results.json. CI/CD run the same lifecycle gate before Release.
- Small prepared base/holdout/stream examples have no shared inference-feature groups.
  Partitions contain 10,086 / 9,738 / 30,176 rows; their hashes are in the manifest.
- The startup RandomForest was freshly rebuilt on base data only. Class weighting
  addresses base-data imbalance; F1 is the declared promotion metric. Its internal
  base evaluation is F1 0.400, recall 0.455, precision 0.357, accuracy 0.685,
  ROC-AUC 0.664. Majority-class accuracy is 0.769. These are modest sample metrics,
  not performance claims about the complete year's population.
- Two-slide PDF draft rendered and visually inspected. Editable JSON and generation
  script are supplied; live status/actual contributions must be updated by the team.

## Test boundaries

The HTTP lifecycle test uses temporary SQLite databases; Airflow Variables and
context/XCom are in-memory substitutes and task bodies are called directly.
Synthetic integration data deliberately gives an easy deterministic signal and is
not used to claim flight-model accuracy. The latency threshold is temporarily zero
only in the rejection test. No champion is preseeded, no production logic is patched,
and no holdout labels are altered to force promotion.

Docker and a PostgreSQL server are unavailable in this environment. Image/OS-layer
builds, Compose networking/permissions, PostgreSQL execution, actual scheduler and
execution API, durable XComs/Variables, Grafana rendering/evaluation, nginx browser
serving, actual Teams receipts and GitHub publishing require the local acceptance
steps in docs/MANUAL_TEST_GUIDE.md. CI workflow files are present; no external CI run,
PR history or Release is fabricated. Sustained-load/crash recovery remains outside
these local functional checks.

Use a fresh final Compose project; its name isolates earlier versions' volumes.
The 89-test suite alone is not proof of all live behavior. The integration gate
addresses the defects found after the earlier suite passed; complete the remaining
acceptance checklist before representing the project as fully demonstrated.
