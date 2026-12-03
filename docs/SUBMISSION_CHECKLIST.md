# Submission checklist and project management

## Engineering sign-off

- [x] First champion is created without manually seeding an alias.
- [x] Real MLflow integer versions are normalized and persisted through the API.
- [x] Backlog drains as 10,000 + 10 rows, with 10,610 total predictions in the lifecycle test.
- [x] HTTP registry/artifact upload/download, reload and rejection pass locally.
- [x] Registry outage preserves the model already serving predictions.
- [x] 89 unit/regression tests pass; strict lint and format checks pass.
- [x] Fresh startup model and protected sample partitions are included.
- [ ] Full Compose build and PostgreSQL initialization pass on the demonstration laptop.
- [ ] Scheduler/metadata/Variables/XCom/retries work under the actual Airflow deployment.
- [ ] Both Grafana dashboards populate, refresh and evaluate rules correctly.
- [ ] Actual Teams messages arrive in Data Quality Alerts and ML Alerts.
- [ ] Per-run GX reports open via nginx in a browser with styling/assets.
- [ ] Restart without deleting volumes preserves DB, models and dashboards.

Local HTTP tests use SQLite and an in-process notification receiver; they do not
check your tenant, PostgreSQL or the deployed scheduler. Their scope is explicit
in VERIFICATION.md. Fill pending boxes with actual evidence rather than assumptions.

## Team plan

| Phase | Navya | Siddharth | Aditya |
|---|---|---|---|
| Understand | Quality panels, report links, release flow | Holdout, F1, aliases, promotion | API/DB/GX and Compose |
| Verify | Fixtures, browser reports, channel receipts | First/repeated training, rejection, archive | Container build, schema/API, pipeline integration |
| Review | Setup guide and demo clarity | Monitoring SQL and model/data contracts | CI/CD and cross-component consistency |
| Rehearse | Quality/alerts/release evidence | MLflow/training/drift evidence | API/GX/Docker evidence |

All three study Docker and Airflow. Record actual effort after two sessions and
rebalance if necessary. Do not claim that planned ownership is past authorship.
The overview mentions 4-5 members; use the instructor-approved three-person roster.

## Defense deliverables

- [ ] Private repository has instructor `alaabakhti` access and the actual current code.
- [ ] Small prepared example data/model are committed; no .env or full raw CSV is committed.
- [ ] Reviewed/squashed feature PRs go to develop; final develop -> main PR is merged.
- [ ] Actual CI and lifecycle jobs pass; main merge creates a semantic Release with notes.
- [ ] Completed feature branches deleted; demonstration uses main.
- [ ] docs/defense_content.json lists all genuinely unfinished/broken features.
- [ ] Slide 2 lists actual DSP 2 contributions only (not inherited DSP 1 maintenance).
- [ ] Regenerated PDF has exactly 2 slides and no draft/unverified claims left unresolved.
- [ ] Two-slide PDF + actual GitHub URL submitted in Teams; one submission per group.
- [ ] Ready main and backup computers, populated dashboards and five demo fixtures outside raw_data.
- [ ] good_data and bad_data cleared deliberately before the demonstration, without erasing DB history.
- [ ] Separate 200+ distinct predicted stream rows prepared for the training demonstration.
- [ ] Rehearsal fits 1 minute slides, 10 minutes demo, 4 minutes questions.
- [ ] Join 15 minutes early; cameras on if online; each person can explain their work.

## Rebuild the slides

Edit docs/defense_content.json, then:

```bash
python -m pip install -r requirements-docs.txt
python scripts/build_defense_slides.py
```

The output is docs/DEFENSE_SLIDES_DRAFT.pdf. Review it, remove unresolved draft
status only when the facts support it, and use that updated two-slide PDF for
submission. Do not submit the supplied draft unchanged as verified acceptance.

## Group registration

One member submits the group setup information in the course General channel:
use case (flight departure delay), dataset (2015 Flight Delays and Cancellations,
https://www.kaggle.com/datasets/usdot/flight-delays), and the three members' full
names. Use your actual registered names and the instructor-approved group size.
The source instruction says 4-5 members; the requested package uses your three
members, so verify that your course roster already records this exception.
