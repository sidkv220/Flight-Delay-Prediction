"""Microsoft Teams notifications for the DAGs.

Two channels, configured in ``.env``:
    TEAMS_DATA_QUALITY_WEBHOOK  -> "Data Quality Alerts" (ingestion DAG)
    TEAMS_ML_WEBHOOK            -> "ML Alerts" (training DAG)

Messages are sent as an Adaptive Card attachment. The supplied Teams Workflow
expects the top-level ``attachments`` array and posts each attachment's
``content`` to the configured channel.
When a webhook is not configured, the message is only printed in the task log:
alerting must never make a DAG fail.
"""

from __future__ import annotations

import os
from urllib.parse import quote

import requests

ALERT_LEVELS = ("medium", "high")  # brief: only medium/high criticality notify Teams


def report_url(report_path: str | None) -> str:
    """Clickable nginx URL of a Data Docs page (``reports/`` is served at ``/reports/``)."""
    if not report_path:
        return ""
    base = os.getenv("REPORTS_BASE_URL", "http://localhost:8085").rstrip("/")
    return f"{base}/reports/{quote(str(report_path).lstrip('/'))}"


def build_card(title: str, facts: dict, text: str = "", link: str = "") -> dict:
    """Teams message payload containing one Adaptive Card."""
    body = [
        {"type": "TextBlock", "size": "Large", "weight": "Bolder", "text": title, "wrap": True}
    ]
    if text:
        body.append({"type": "TextBlock", "text": text, "wrap": True})
    if facts:
        body.append(
            {
                "type": "FactSet",
                "facts": [{"title": str(k), "value": str(v)} for k, v in facts.items()],
            }
        )
    card = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.4",
        "body": body,
    }
    if link:
        card["actions"] = [
            {"type": "Action.OpenUrl", "title": "Open the Data Docs report", "url": link}
        ]
    return {
        "attachments": [
            {"contentType": "application/vnd.microsoft.card.adaptive", "content": card}
        ]
    }


def post_to_teams(webhook: str, payload: dict) -> bool:
    """Send the payload; return True when Teams accepted it. Never raises."""
    if not webhook:
        print(f"[alert] no webhook configured, message only logged: {payload}")
        return False
    try:
        response = requests.post(webhook, json=payload, timeout=10)
        if response.status_code >= 300:
            print(f"[alert] Teams answered {response.status_code}: {response.text[:300]}")
            return False
        return 200 <= response.status_code < 300
    except requests.RequestException as exc:
        print(f"[alert] could not reach Teams: {exc}")
        return False


def should_alert(criticality: str) -> bool:
    """Return True for the criticality levels that must notify Teams (medium, high)."""
    return str(criticality).strip().lower() in ALERT_LEVELS


def send_data_quality_alert(file_name: str, result: dict) -> bool:
    """Ingestion alert, sent ONLY for medium or high criticality (avoids alert fatigue)."""
    level = str(result.get("criticality", "none")).lower()
    if not should_alert(level):
        print(f"[alert] {file_name}: criticality={level}, no Teams notification.")
        return False

    errors = result.get("error_breakdown") or {}
    summary = ", ".join(f"{name}: {count}" for name, count in sorted(errors.items())) or "n/a"
    link = report_url(result.get("report_path"))
    facts = {
        "File": file_name,
        "Criticality": level.upper(),
        "Invalid rows": f"{result.get('invalid_rows')}/{result.get('total_rows')} "
        f"({result.get('invalid_pct')}%)",
        "Missing columns": ", ".join(result.get("missing_columns") or []) or "none",
        "Errors": summary,
        "Report": link or "not available",
    }
    payload = build_card(f"Data quality alert: {level.upper()}", facts, link=link)
    return post_to_teams(os.getenv("TEAMS_DATA_QUALITY_WEBHOOK", ""), payload)


def send_ml_alert(title: str, facts: dict, text: str = "") -> bool:
    """Training DAG notification for the ML Alerts channel."""
    return post_to_teams(os.getenv("TEAMS_ML_WEBHOOK", ""), build_card(title, facts, text))
