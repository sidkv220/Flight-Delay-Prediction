# Defense preparation

Follow MANUAL_TEST_GUIDE.md for actual acceptance. Submit two PDF slides and the
real repository URL. Slide 1 lists every unfinished or broken feature; slide 2 lists
actual current-defense contributions, not proposed work from team/.

Rehearse 1 minute slides, 10 minutes demonstration, 4 minutes Q&A. Use one running
computer; keep a ready backup. Build meaningful dashboard history ahead of time.
Keep the database history while emptying only good_data and bad_data before demo.

The five prepared files are required ingestion/prediction fixtures. They are not
sufficient to trigger training; pre-stage 200+ fresh, distinct, predicted stream
records separately. Show a completed evaluation/rejection where training is too
slow for the slot, identify it as recorded run history, and show live reload/version
and dashboard changes. Only demonstrated functioning features count.

Everyone explains Docker and Airflow. Aditya explains API/GX contracts; Siddharth
explains holdout/promotion/drift; Navya explains quality panels, routing, nginx and
release/demo evidence, subject to actual team ownership after review.
