# Siddharth - API, evaluation and ML lifecycle

Planned effort: about 20 hours, adjusted after two sessions; not recorded labor.

- API/schema/database/model-loader review and API tests (5 h): single/batch,
  history, invalid input, idempotent retries, version consistency and failed reload.
- Protected data partitions and model artifacts (3 h): verify feature identity,
  holdout disjointness, prepared dataset hashes and bundled model metadata.
- Training/promotion/rejection/archive and registry checks (7 h): run a supported
  Linux/CI lifecycle route; separately verify actual deployed Airflow training
  after 200 eligible new rows. A skipped run at 36/200 is not a promotion test.
- ML dashboard, drift SQL and alert rules (3 h): populated baseline/current-model
  comparisons, numerical/categorical drift and actual ML-channel receipt.
- Cross-review and rehearsal (2 h).

Acceptance: candidate and champion share the protected test; F1/performance gates
are respected; bootstrap, rejection and reload failures preserve correct state;
only accepted promotion sets the baseline; archive/reload behavior is observed.
Report baseline accuracy 68.48%, majority accuracy 76.91%, F1 0.40 honestly.
Do not promise predictive quality from the number of passing software tests.
Technical reviewer: Aditya. Coordinate UI contract changes with Navya.
