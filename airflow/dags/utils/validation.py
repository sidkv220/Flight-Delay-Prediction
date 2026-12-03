"""Data-quality validation of one ingested file with Great Expectations (GX Core 1.x).

Everything the pipeline decides comes from the GX validation result:

* which rows are valid / invalid      -> ``unexpected_index_list`` of every failed expectation
* the error statistics for the DB     -> counts per error type and per category
* the criticality of the file         -> invalid-row percentage + missing columns
* the HTML report for the Teams alert -> GX Data Docs page of this validation run

GX objects used (as required by the brief):
    Expectation Suite      ``flights_suite``       all rules (``build_expectation_suite``)
    Validation Definition  ``flights_validation``  pairs the batch definition with the suite
    Checkpoint             ``flights_checkpoint``  runs the validation + the UpdateDataDocs action
    Data Docs              auto-generated HTML, served by nginx

Every expectation carries ``meta = {"category": ..., "error_type": ...}``. The
category is one of the five error categories monitored in Grafana:
completeness, validity, consistency, schema, type.

How types are validated: the file is read with every column as TEXT, so a value
like ``"abc"`` in DISTANCE is kept as-is and caught by a regex expectation
(category ``type``). For range checks GX needs numbers, so each numeric column
gets a parsed companion column ``<COLUMN>__number`` (non-numeric text becomes
null there and is therefore not counted twice).

Great Expectations is imported inside the functions, not at the top of the module:
Airflow parses DAG files every few seconds and a heavy top-level import would slow
down every parse.
"""

from __future__ import annotations

import os
from contextlib import suppress
from pathlib import Path

import pandas as pd

from utils.dataset import AIRLINES, AIRPORT_COLUMNS, NUMERIC_COLUMNS, RAW_COLUMNS

# Validation rules (the column names come from utils/dataset.py)
EXPECTED_COLUMNS = RAW_COLUMNS
NUMBER_SUFFIX = "__number"
AIRPORT_REGEX = r"^[A-Z]{3}$"
NUMBER_REGEX = r"^-?\d+(?:\.\d+)?$"
INTEGER_COLUMNS = ("SCHEDULED_DEPARTURE", "DAY_OF_WEEK")

# Plausible ranges (validity). DISTANCE: longest US domestic route is ~4,983 miles.
RANGES = {
    "SCHEDULED_DEPARTURE": (0, 2359),  # HHMM
    "DAY_OF_WEEK": (1, 7),
    "DISTANCE": (1, 5000),  # miles
    "DEPARTURE_DELAY": (-120, 2000),  # minutes; -999 etc. are impossible values
}

CATEGORIES = ["completeness", "validity", "consistency", "schema", "type"]

SUITE_NAME = "flights_suite"
DATASOURCE_NAME = "ingestion_files"
ASSET_NAME = "ingested_file"
BATCH_DEFINITION_NAME = "whole_file"
VALIDATION_NAME = "flights_validation"
CHECKPOINT_NAME = "flights_checkpoint"

_REFERENCE_DIR = Path(__file__).resolve().parent.parent / "gx"


def load_known_airports() -> list[str]:
    """IATA airport codes seen in the training data (reference list, versioned in git)."""
    path = _REFERENCE_DIR / "reference_airports.txt"
    return sorted({line.strip() for line in path.read_text().splitlines() if line.strip()})


# Criticality (exactly the rule from the brief)
def criticality(invalid_pct: float, missing_columns: list[str] | None = None) -> str:
    """high: missing column OR > 50% invalid · medium: 10-50% · low: > 0 and < 10% · none: 0%."""
    if missing_columns:
        return "high"
    if invalid_pct > 50:
        return "high"
    if invalid_pct >= 10:
        return "medium"
    if invalid_pct > 0:
        return "low"
    return "none"


# Expectation Suite
def _meta(category: str, error_type: str) -> dict:
    """Metadata stored on an expectation: its error category and error type."""
    if category not in CATEGORIES:
        raise ValueError(f"unknown error category: {category}")
    return {"category": category, "error_type": error_type}


def build_expectation_suite(gx):
    """All data-quality rules for the flights files, grouped by error category."""
    import great_expectations.expectations as gxe

    suite = gx.ExpectationSuite(name=SUITE_NAME)
    add = suite.add_expectation

    # schema — the file must contain every required column
    add(
        gxe.ExpectTableColumnsToMatchSet(
            column_set=EXPECTED_COLUMNS, exact_match=False, meta=_meta("schema", "missing_column")
        )
    )

    # completeness — no empty value in a required column
    for col in EXPECTED_COLUMNS:
        add(
            gxe.ExpectColumnValuesToNotBeNull(
                column=col, meta=_meta("completeness", f"null_{col.lower()}")
            )
        )

    # type — numeric columns must contain numbers (checked on the raw text)
    for col in NUMERIC_COLUMNS:
        add(
            gxe.ExpectColumnValuesToMatchRegex(
                column=col, regex=NUMBER_REGEX, meta=_meta("type", f"wrong_type_{col.lower()}")
            )
        )

    # validity — values inside their plausible range + airport code format
    for col, (low, high) in RANGES.items():
        add(
            gxe.ExpectColumnValuesToBeBetween(
                column=f"{col}{NUMBER_SUFFIX}",
                min_value=low,
                max_value=high,
                meta=_meta("validity", f"{col.lower()}_out_of_range"),
            )
        )
    for col in AIRPORT_COLUMNS:
        add(
            gxe.ExpectColumnValuesToMatchRegex(
                column=col,
                regex=AIRPORT_REGEX,
                meta=_meta("validity", f"{col.lower()}_format_mismatch"),
            )
        )

    for col in INTEGER_COLUMNS:
        add(
            gxe.ExpectColumnValuesToBeInSet(
                column=f"{col}__integer",
                value_set=[True],
                meta=_meta("type", f"non_integer_{col.lower()}"),
            )
        )
    add(
        gxe.ExpectColumnValuesToBeInSet(
            column="SCHEDULED_DEPARTURE__valid_minutes",
            value_set=[True],
            meta=_meta("validity", "invalid_departure_minutes"),
        )
    )

    # consistency — known categories, cross-field rule, no duplicated rows
    add(
        gxe.ExpectColumnValuesToBeInSet(
            column="AIRLINE", value_set=AIRLINES, meta=_meta("consistency", "unknown_airline")
        )
    )
    airports = load_known_airports()
    for col in AIRPORT_COLUMNS:
        add(
            gxe.ExpectColumnValuesToBeInSet(
                column=col, value_set=airports, meta=_meta("consistency", f"unknown_{col.lower()}")
            )
        )
    add(
        gxe.ExpectSelectColumnValuesToBeUniqueWithinRecord(
            column_list=AIRPORT_COLUMNS, meta=_meta("consistency", "same_origin_and_destination")
        )
    )
    add(
        gxe.ExpectCompoundColumnsToBeUnique(
            column_list=EXPECTED_COLUMNS, meta=_meta("consistency", "duplicate_row")
        )
    )
    return suite


# Batch preparation
def prepare_batch(raw: pd.DataFrame) -> pd.DataFrame:
    """Return the dataframe GX validates: raw text columns + parsed numeric companions."""
    batch = raw.copy()
    for col in batch.columns:
        if batch[col].dtype == object:
            batch[col] = batch[col].str.strip().replace("", None)
    for col in NUMERIC_COLUMNS:
        if col in batch.columns:
            batch[f"{col}{NUMBER_SUFFIX}"] = pd.to_numeric(batch[col], errors="coerce")
    for col in INTEGER_COLUMNS:
        if col in batch.columns:
            numeric = batch[f"{col}{NUMBER_SUFFIX}"]
            batch[f"{col}__integer"] = numeric.isna() | numeric.mod(1).eq(0)
    if "SCHEDULED_DEPARTURE" in batch.columns:
        numeric = batch[f"SCHEDULED_DEPARTURE{NUMBER_SUFFIX}"]
        batch["SCHEDULED_DEPARTURE__valid_minutes"] = numeric.isna() | numeric.mod(100).lt(60)
    return batch


# GX objects (idempotent: the code above is the single source of truth)
def _upsert(store, obj):
    """Add a GX object, replacing an older stored version with the same name."""
    try:
        return store.add_or_update(obj)
    except Exception:  # noqa: BLE001 - some GX objects cannot be updated in place
        with suppress(Exception):
            store.delete(obj.name)
        return store.add(obj)


def get_checkpoint(context):
    """Create or update the GX data source, suite, validation definition and checkpoint.

    The code is the single source of truth: every run re-applies the suite defined in
    ``build_expectation_suite`` and returns the checkpoint that runs it.
    """
    import great_expectations as gx
    from great_expectations.checkpoint import UpdateDataDocsAction

    try:
        data_source = context.data_sources.get(DATASOURCE_NAME)
    except Exception:  # noqa: BLE001
        data_source = context.data_sources.add_pandas(DATASOURCE_NAME)
    try:
        asset = data_source.get_asset(ASSET_NAME)
    except Exception:  # noqa: BLE001
        asset = data_source.add_dataframe_asset(name=ASSET_NAME)
    try:
        batch_definition = asset.get_batch_definition(BATCH_DEFINITION_NAME)
    except Exception:  # noqa: BLE001
        batch_definition = asset.add_batch_definition_whole_dataframe(BATCH_DEFINITION_NAME)

    suite = _upsert(context.suites, build_expectation_suite(gx))
    validation = _upsert(
        context.validation_definitions,
        gx.ValidationDefinition(name=VALIDATION_NAME, data=batch_definition, suite=suite),
    )
    return _upsert(
        context.checkpoints,
        gx.Checkpoint(
            name=CHECKPOINT_NAME,
            validation_definitions=[validation],
            actions=[UpdateDataDocsAction(name="update_data_docs")],
            result_format={"result_format": "COMPLETE"},
        ),
    )


# Turning the GX result into pipeline statistics
def row_level_failures(expectation_results):
    """Yield (category, error_type, failing row indexes) for each failed row-level expectation.

    Schema results are skipped (missing columns are counted separately) and so are
    failures without row indexes (e.g. an expectation on a column that is missing).
    """
    for result in expectation_results:
        if result.success:
            continue
        meta = result.expectation_config.meta or {}
        category = meta.get("category", "validity")
        indexes = (result.result or {}).get("unexpected_index_list")
        if category == "schema" or not indexes:
            continue
        error_type = meta.get("error_type", result.expectation_config.type)
        yield category, error_type, [int(i) for i in indexes]


def summarise(expectation_results, total_rows: int, present_columns) -> dict:
    """Build the row split and the statistics from the GX expectation results.

    ``expectation_results`` is ``ExpectationSuiteValidationResult.results``; every
    failed row-level expectation contributes its ``unexpected_index_list``.
    """
    missing_columns = [c for c in EXPECTED_COLUMNS if c not in present_columns]
    invalid_rows: set[int] = set()
    error_breakdown: dict[str, int] = {}
    category_counts = dict.fromkeys(CATEGORIES, 0)

    for category, error_type, indexes in row_level_failures(expectation_results):
        invalid_rows.update(indexes)
        error_breakdown[error_type] = error_breakdown.get(error_type, 0) + len(indexes)
        category_counts[category] += len(indexes)

    if missing_columns:  # a missing required column makes the whole file unusable
        invalid_rows = set(range(total_rows))
        error_breakdown["missing_column"] = len(missing_columns)
        category_counts["schema"] = len(missing_columns)

    invalid = sorted(invalid_rows)
    valid = [i for i in range(total_rows) if i not in invalid_rows]
    invalid_pct = round(100.0 * len(invalid) / total_rows, 2) if total_rows else 0.0
    return {
        "total_rows": int(total_rows),
        "valid_rows": len(valid),
        "invalid_rows": len(invalid),
        "invalid_pct": invalid_pct,
        "criticality": criticality(invalid_pct, missing_columns),
        "valid_index": valid,
        "invalid_index": invalid,
        "missing_columns": missing_columns,
        "category_counts": category_counts,
        "error_breakdown": error_breakdown,
    }


def validate_file(raw: pd.DataFrame, reports_dir: str, file_name: str | None = None) -> dict:
    """Run the GX checkpoint on one file and return the pipeline statistics.

    ``raw`` must be read with ``dtype=str`` and a default RangeIndex.
    ``report_path`` in the result is the Data Docs page of THIS run, relative to
    ``reports_dir`` (nginx serves ``reports_dir`` at ``/reports/``). ``file_name`` is
    used as the GX run name, so each report in Data Docs shows which file it is about.
    """
    import great_expectations as gx
    from great_expectations.core.run_identifier import RunIdentifier

    raw = raw.reset_index(drop=True)
    os.makedirs(reports_dir, exist_ok=True)
    context = gx.get_context(mode="file", project_root_dir=reports_dir)
    checkpoint = get_checkpoint(context)

    checkpoint_result = checkpoint.run(
        batch_parameters={"dataframe": prepare_batch(raw)},
        run_id=RunIdentifier(run_name=file_name or "ingested_file"),
    )
    identifier, suite_result = next(iter(checkpoint_result.run_results.items()))

    missing = set(EXPECTED_COLUMNS) - set(raw.columns)
    if not missing and any(
        (item.exception_info or {}).get("raised_exception") for item in suite_result.results
    ):
        raise RuntimeError("A GX expectation failed to execute; no data was accepted")
    summary = summarise(suite_result.results, len(raw), set(raw.columns))
    summary["gx_success"] = bool(suite_result.success)
    summary["report_path"] = _report_path(context, identifier, reports_dir)
    if not summary["report_path"]:
        raise RuntimeError("GX did not produce a Data Docs report")
    return summary


def _report_path(context, identifier, reports_dir: str) -> str | None:
    """Relative path of the Data Docs HTML page for one validation run."""
    for site in context.get_docs_sites_urls(resource_identifier=identifier):
        url = site.get("site_url") or ""
        if url.startswith("file://"):
            absolute = url[len("file://") :]
            return os.path.relpath(absolute, os.path.abspath(reports_dir)).replace(os.sep, "/")
    return None
