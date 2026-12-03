# Engineering changes

- ModelLoader publishes model/version/source as one locked state. Inference captures
  it once; a concurrent reload cannot mislabel predictions. File models have content
  hashes in their versions. Registry versions are loaded by immutable version URI.
- Prediction batches support transactional idempotency IDs; committed retries return
  the same response, and mismatched key reuse returns HTTP 409.
- GX is the single validation source. Added integer, HHMM-minute and nonfinite input
  checks, explicit expectation/report failure, and idempotent split/statistics writes.
- Read-and-delete ingestion has retries disabled so it cannot consume another raw
  file on task retry. The course-required deletion is not a durable message queue;
  infrastructure failure at that boundary can still require restoring the raw file.
- Base/holdout/stream groups use stable inference-feature fingerprints. Training
  rejects holdout overlap and deduplicates data. Generators use stream only.
- Training accepts only already-predicted files; archive cannot preempt scheduled
  inference. Registry outages are not silently interpreted as no champion. API
  reload verifies expected version; rejection/promotion alerts fail visibly.
- Drift uses a real recent-data minimum and current-model baseline alignment.
  Grafana template dollar variables are escaped for provisioning.
- Existing one-Postgres architecture is retained; builds include pip dependency checks.
- Strict Ruff/Flake8/format gates are included in CI and CD. Repeated banners were
  removed; shared validation/preparation/training logic stays in focused helpers.
- Startup model was rebuilt on isolated base data; original uploaded pickle was
  replaced. Modest model metrics and majority baseline are recorded honestly.

This is an improved local project package. No GitHub PR, release, external message
or deployment was created. See VERIFICATION.md for actual executed checks.

## Final revision after independent testing

- Missing champion is resolved from registered-model aliases. Genuine outages propagate.
- MLflow version integers are normalized to strings at the boundary before API writes.
- Scheduled inference selects whole files up to 10,000 rows, then drains the remainder
  on the next run. No file is silently truncated or marked processed prematurely.
- API and ingestion now both reject unknown airline codes.
- Class-weighted RandomForest uses F1 as its declared promotion metric; accuracy is
  retained as a diagnostic. Candidate/champion F1 scores persist with each evaluation.
- CI/CD include a reusable real-HTTP lifecycle check with fresh services and synthetic
  data. The previous bugs are regression-tested without seeding or patching champions.
- Offline stack checks surface HTTP/auth failures and cannot pass requested training
  when it skips. Prepared examples remain available to a clean Git clone.
