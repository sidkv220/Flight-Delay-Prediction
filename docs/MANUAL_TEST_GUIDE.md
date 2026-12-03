# Local acceptance tests

Read VERIFICATION.md first: local tests are not a substitute for these live checks.
Use a fresh disposable database for a first run. Keep historical monitoring data
for defense rehearsal; do not destroy volumes during preparation.

1. Configure `.env`, including both actual Teams channels, then run
   `docker compose up --build -d`. Confirm healthy API, MLflow, Airflow, no import
   errors (`docker compose exec airflow-scheduler airflow dags list-import-errors`),
   and `python scripts/check_stack.py`. Dockerfile dependency checks must pass.
2. Keep the five fixtures outside raw_data. Copy them in one by one; trigger/wait
   for ingestion and scheduled prediction. Expect all-error=10 bad/high, three
   clean=10 good each, mixed=6 good+4 bad/medium. Every file has ten rows.
   The ingestion DB file name includes a content fingerprint for idempotency.
3. Open the actual per-run GX report via nginx, including CSS/JS. Confirm the
   medium/high ingestion notifications arrive in Data Quality Alerts and their
   links open on the demonstration machine. Low/clean files must not notify.
4. Test single inference and label-free batch CSV through Streamlit. Both display
   inputs and results as dataframes. Confirm history start/end/source filters.
   Confirm saved features, source and model version in PostgreSQL.
5. Verify the prediction no-data run has both tasks skipped. Airflow 3.0.3 calls
   the aggregate run successful when its leaves are skipped; it has no skipped
   terminal run state. Explain this platform/brief conflict honestly.
6. Generate at least 30 ten-row clean stream files. Ingest them and allow scheduled
   prediction to finish before triggering training. Five defense fixtures alone
   provide only 36 good rows and cannot satisfy the 200-row training threshold.
   Use 50 files if duplicates/errors reduce the count. Never lower the gate to
   conceal insufficient data. Repeat until 200 distinct usable records accumulate.
7. Trigger training. Inspect logged params, metrics, model version, comparison,
   inference latency and the fixed holdout. On first promotion confirm alias,
   baseline rows, API version and both archive/reload tasks. Record container start
   time before and after to prove hot reload without restart.
8. Produce another candidate. Show both a successful promotion and a rejected/slow
   candidate using a separate disposable test configuration if needed. Do not edit
   real holdout labels to engineer a result. Rejection must preserve alias/baseline,
   retain files, log reason and deliver an ML Alerts notification.
9. Retrigger prediction after an injected client timeout using the same request ID;
   prediction count must not increase twice. Reload during traffic and verify every
   saved version matches the actual inference model. Failed reload preserves the model.
10. In Grafana confirm both populated dashboards, all five categories, numerical and
    categorical drift, and changing prediction behavior. Exercise at least two rules
    per dashboard and confirm actual receipt in the appropriate Teams channels.
    Test contact points separately; contact tests alone do not prove rule evaluation.
11. `python scripts/check_stack.py --demo` and `--training` provide supporting checks,
    but inspect channel receipts and browser rendering yourself. Polling may take
    several minutes. For a no-webhook local session, expect notification tasks to fail.
12. Merge reviewed code to main, confirm the real semantic Release and repeat the
    demonstration from main. Maintain a ready backup machine.

Before defense: actual two-slide PDF (broken/unfinished features, then actual DSP 2
contributions), GitHub link, populated dashboards, clean good/bad folders and five
fixtures prepared outside raw_data. Rehearse ~1 min slides + 10 min demo + 4 min Q&A.
Every member must understand Docker and Airflow. Do not present proposed ownership
as evidence of past individual authorship.

## Reproducible drift feed

After a champion/baseline exists, use only the protected stream file to prepare a
long-distance, AA/UA-heavy feed. The supplied stream has enough eligible rows for
30 ten-row files. This changes both the distance mean and airline mix without
injecting invalid inputs or touching holdout data.

```bash
python -c "import pandas as pd; d=pd.read_csv('data/raw/flights_clean.csv'); d=d[(d.DISTANCE>=2000)&d.AIRLINE.isin(['AA','UA'])]; d.sample(n=300,random_state=42).to_csv('data/raw/drift_pool.csv',index=False)"
python scripts/split_dataset.py data/raw/drift_pool.csv data/raw_data 30
```

Ingestion and prediction need time to consume the feed; do not expect thirty files
to be ingested instantly. Confirm the current champion processes enough of these
rows, then inspect numerical/categorical drift scores, rule Pending/Firing states
and actual ML-channel receipt. Earlier normal predictions in the 30-minute window
can dilute drift; observe the measured score rather than asserting an alert will
fire immediately. The rule's five-minute pending duration still applies. Keep the
history for the defense; prepare this before the slot.
