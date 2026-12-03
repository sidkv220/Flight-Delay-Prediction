# GitHub push guide - latest uploaded project

Prepared 16 November 2026. Use these packages instead of the previous split.
The supplied source is the user's latest laptop ZIP, including CSV exports,
Teams alert changes, Compose changes and LOCAL_TEST_REPORT.md.

## 1. Ownership, layout and honesty

Navya: easier UI/docs/fixture/configuration work. Siddharth: medium-hard API/ML
work. Aditya: medium-hard pipeline/platform/CI work. Plan approximately 20 hours
of review, testing and explanation per member, then rebalance based on real time.
Equal file counts would not imply equal effort.

Each package contains files/, FILES.txt, TASKS.md, PACKAGE_MANIFEST.json and
handoff.py. FILES.txt names the exact owned repository paths. Only the CONTENTS
of files/ go into the repository, in their original structure. Keep the package
wrapper OUTSIDE your cloned repository. The helper previews by default; --apply
copies and stages owned paths only. It never commits or pushes.

All three packages combine into ONE application. An individual package cannot
run alone. Ownership is future review/maintenance responsibility, not proof that
someone independently authored imported code. Each person must understand and
actually test their part, use their own account and record actual contributions.

The uploaded LOCAL_TEST_REPORT.md is historical laptop evidence, not a new test
run here. Its referenced reports/local-test-evidence files were not included in
the upload. Keep these statuses honest: lifecycle/live promotion blocked; Teams
receipt unconfirmed; GitHub not tested; Airflow recovered after an extra restart.
Use the dedicated CSV button; the built-in table icon remains a known issue.

## 2. NEW repository: Aditya pushes first

The uploaded report says this folder was not a Git checkout. Use this path only
if starting a new repository; an existing repository must use section 6 instead.

On GitHub create a private repository initialized with a README on main. Invite
Navya and Siddharth by their actual GitHub usernames and wait for acceptance.
Add the instructor account required by your original brief (the project guide
names alaabakhti; confirm it). Follow course review/protection rules where your
GitHub plan permits. No direct application pushes to main/develop.

Extract the packages BESIDE the clone. Example: one parent contains YOUR-REPO/,
Aditya_Push_Package/, Siddharth_Push_Package/ and Navya_Push_Package/.
Replace YOUR-OWNER and YOUR-REPO. Git/Python commands work in Git Bash; use py -3
or python3 if python is unavailable. Configure your own actual name/email locally.
Keep line endings unchanged with the local Git setting below.

```text
git clone https://github.com/YOUR-OWNER/YOUR-REPO.git
cd YOUR-REPO
git config user.name "YOUR ACTUAL NAME"
git config user.email "YOUR VERIFIED GITHUB EMAIL"
git config core.autocrlf false
git switch -c develop
git push -u origin develop
git switch -c feature/project-integration
python ../Aditya_Push_Package/handoff.py .
python ../Aditya_Push_Package/handoff.py . --apply
git diff --cached --stat
git diff --cached --name-only
git commit -m "chore(import): add reviewed pipeline and platform files"
git push -u origin feature/project-integration
```

Review staged paths/content before commit. The initial application is incomplete.
Do not open the integration PR until all three pushes are finished. Only one
member pushes to this shared assembly branch at a time. Tell Siddharth when done.
The original seed README will be replaced by Navya's real README on the last push.

## 3. Siddharth pushes second

Wait for Aditya, clone the same repository with your own account, and extract
your package beside your clone. These commands assume a fresh local clone.

```text
git clone https://github.com/YOUR-OWNER/YOUR-REPO.git
cd YOUR-REPO
git config user.name "YOUR ACTUAL NAME"
git config user.email "YOUR VERIFIED GITHUB EMAIL"
git config core.autocrlf false
git fetch origin
git switch --track origin/feature/project-integration
git pull --ff-only
python ../Siddharth_Push_Package/handoff.py .
python ../Siddharth_Push_Package/handoff.py . --apply
git diff --cached --stat
git diff --cached --name-only
git commit -m "chore(import): add reviewed API and ML lifecycle files"
git push origin HEAD:feature/project-integration
```

Aditya's commit must remain in history. Only your owned paths should be staged.
No tests or full-stack startup are expected to pass on a partial application.
Tell Navya when the push succeeds. Stop shared-branch changes while she imports.
If you already have this branch locally, use git switch feature/project-integration
instead of --track, then git pull --ff-only.

## 4. Navya pushes last

Wait for Siddharth. Clone with your own account and extract your package beside
the clone. Run these from the repository root, not the files/ wrapper.

```text
git clone https://github.com/YOUR-OWNER/YOUR-REPO.git
cd YOUR-REPO
git config user.name "YOUR ACTUAL NAME"
git config user.email "YOUR VERIFIED GITHUB EMAIL"
git config core.autocrlf false
git fetch origin
git switch --track origin/feature/project-integration
git pull --ff-only
python ../Navya_Push_Package/handoff.py .
python ../Navya_Push_Package/handoff.py . --apply
git diff --cached --stat
git diff --cached --name-only
git commit -m "chore(import): add reviewed UI docs and demo assets"
git push origin HEAD:feature/project-integration
```

All three packages are now present. Navya owns the regenerated final source
checksum file, which describes the complete provided snapshot. It is not an
attribution record. No wrapper folder/ZIP should be committed inside the repo.
Tell Aditya the branch is complete. Use README_FIRST.md and TASKS.md for your
functional checks. Ask for technical review rather than changing API contracts
or alert SQL without coordination.

## 5. Verify, review, merge and release

Aditya fetches the completed branch; all members review their assigned scope.
Use Python 3.12. Create a venv OUTSIDE or ignored inside the clone as appropriate.
On Git Bash with a venv in the project parent, activation is
source ../.venv/Scripts/activate. With a local Windows venv use
source .venv/Scripts/activate. PowerShell uses .venv\Scripts\Activate.ps1.

```text
git switch feature/project-integration
git pull --ff-only
python -m pip install -r requirements-dev.txt
python -m pip check
python -m ruff check .
python -m ruff format --check .
python -m flake8 .
python -m pytest -q
python scripts/setup_env.py
docker compose config --quiet
docker compose up -d --build
python scripts/check_stack.py
```

Keep .env private. Configure both real Teams destinations locally, without
sharing URLs. The expected supplied unit-test baseline is 89 passed, but rerun
on your merged checkout. New valid tests can increase that count. Fresh CI is
required; old reports and source files are not proof of a new successful run.

Open one PR feature/project-integration -> develop. Aditya reviews Siddharth/Navya;
Siddharth reviews Aditya; Navya verifies docs/UI behavior. Require another member's
approval and green CI (separate lint, unit and lifecycle checks). Use the course's
squash-merge rule documented in docs/REQUIREMENTS.md. A squash combines the imports;
retain the PR discussion and accurate contributor descriptions rather than
claiming separate commits survive on develop. Do not fabricate author history.
Enable actual required check names after the first full CI run exposes them.

Then open develop -> main, review and pass checks before merge. CD should produce
a semantic tag and Release after main is updated. The first is v1.0.0 if no prior
semantic tags exist. Confirm the actual Release and target commit. Do not manually
claim a Release from the presence of workflow YAML alone.

Submit the real private repository URL and final two-slide defense PDF as the
original course brief requires. Confirm the three-member roster exception; the
internal coverage document says the original overview specified 4-5 members.
The supplied defense slides are still a DRAFT and must reflect actual work.

## 6. EXISTING repository and future changes

Preserve your existing .git/history/remotes. Do not reinitialize or force-push.
Preview this snapshot before replacing anything: your repository may have newer
fixes. If there are no differences, no empty or artificial commit is needed.

Each member uses a separate feature branch from updated develop, in the same
coordination order Aditya, Siddharth, Navya. Suggested branches:
feature/pipeline-platform, feature/api-ml-lifecycle, feature/ui-docs-quality.

```text
git fetch origin
git switch develop
git pull --ff-only
git switch -c feature/REPLACE-WITH-YOUR-SCOPE
python ../YOUR-NAME_Push_Package/handoff.py .
```

Replace scope and YOUR-NAME. Only use --apply if ALL previewed replacements are
intended; otherwise manually port the needed edits, preserving newer fixes.
Review the actual diff, run checks, commit only genuine changes, then:

```text
git push -u origin HEAD
```

Open a reviewed PR into develop, squash after checks pass, then delete the
completed feature branch. Cross-owned changes require the other owner's review.
The shared bootstrap branch is only for initial assembly, not normal development.
If develop is absent, create it once from the team's current trusted baseline.

## 7. Troubleshooting and safe boundaries

- Helper says not clean: inspect git status and preserve/review your own work.
  It copies nothing in this case. Never blindly discard files.
- Missing package path: extract beside the clone; run from the repository root.
- No differences: the paths already match. Record real tests/review; no fake commit.
- Non-fast-forward push: stop concurrent assembly work; fetch and reconcile with
  the other member. Rebase only your unshared changes; never force-push.
- CSV helper import error: check webapp/csv_export.py and COPY in Dockerfile.
- Lifecycle on Windows: the report records a Waitress/worker-option blocker;
  use a supported Linux/CI route. This packaging does not fix that blocker.
- Historical evidence links: reports/local-test-evidence is excluded from the
  upload. Collect fresh sanitized logs/screenshots separately if required.
- Do not commit .env, full raw datasets, runtime CSV outputs, databases, volumes,
  virtualenvs, caches or webhook URLs. Bundled small CSVs/model.pkl are intentional.
- This split does not certify all course requirements or guarantee a grade.
  The original project briefs were supplied separately and inform the review PDF.

## 8. Packaging changes and preserved files

Application implementation, latest alert payloads, Compose settings, model/data,
CSV export code and the uploaded test report are preserved byte-for-byte.
Only ownership notes, GitHub handoff instructions and source checksums are updated.
Five missing empty-folder .gitkeep placeholders are restored. The accidental
zero-byte root .py file is omitted. No secrets file was included in the ZIP scan.
Planned contributions are not rewritten as completed authorship.
