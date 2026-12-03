# Navya - easier tasks, with technical review

Planned effort: about 20 hours, to be adjusted after two work sessions.
This is an estimate, not a record of completed work.

- UI and CSV export checks (5 h): Home, single prediction, six-row batch,
  saved history/date/source filters and the dedicated CSV export button.
  Ensure csv_export.py is copied by the webapp Dockerfile. Do not claim the
  small built-in table download icon works; the user reported it still fails.
- Demo fixtures and their generator/tests (3 h): all-error 0 good/10 bad;
  three clean files each 10 good/0 bad; mixed 6 good/4 bad.
- Quality dashboard and simple provisioning (4 h): labels, units, five panels,
  refresh, contact-point setup and nginx report links. Ask Aditya for networking
  help and Siddharth for alert-rule interpretation. Never commit webhook URLs.
- Documentation, slides and submission preparation (6 h): update stale pending
  labels with actual evidence, regenerate the two-slide PDF, verify links and
  keep known issues visible. Instructor group-size approval needs confirmation.
- Package review and joint rehearsal (2 h).

Acceptance: CSV downloads open with the displayed row count; the UI uses only
API calls; report links render; README instructions reproduce the setup; final
slides describe actual completed contributions. Technical reviewer: Aditya;
Siddharth reviews changes to the UI/API contract or Grafana alert behavior.
