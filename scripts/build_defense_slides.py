"""Render the required two-slide PDF from editable, honest submission content.

Install requirements-docs.txt, edit docs/defense_content.json, then run this file.
Do not present planned ownership or unverified live status as completed work.
"""

import json
from html import escape
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph

ROOT = Path(__file__).resolve().parents[1]
PAGE_WIDTH, PAGE_HEIGHT = landscape(A4)
MARGIN = 42
NAVY = colors.HexColor("#14283F")
TEAL = colors.HexColor("#087E8B")
BODY = ParagraphStyle("body", fontName="ProjectSans", fontSize=16, leading=23, textColor=NAVY)
SMALL = ParagraphStyle("small", parent=BODY, fontSize=11, leading=15)


def paragraph(page, text: str, x: float, y: float, width: float, style=BODY) -> float:
    """Draw wrapped text, returning its bottom coordinate."""
    block = Paragraph(escape(text), style)
    _, height = block.wrap(width, PAGE_HEIGHT)
    block.drawOn(page, x, y - height)
    return y - height


def heading(page, title: str, number: int, status: str) -> None:
    """Apply the same frame to both slides."""
    page.setFillColor(NAVY)
    page.rect(0, PAGE_HEIGHT - 128, PAGE_WIDTH, 128, fill=1, stroke=0)
    page.setFillColor(colors.HexColor("#70D8D0"))
    page.setFont("ProjectSans-Bold", 11)
    page.drawString(MARGIN, PAGE_HEIGHT - 38, "DSP 2  /  FLIGHT DELAY PREDICTION")
    page.setFillColor(colors.white)
    page.setFont("ProjectSans-Bold", 28)
    page.drawString(MARGIN, PAGE_HEIGHT - 84, title)
    page.setFillColor(NAVY)
    page.setFont("ProjectSans", 10)
    page.drawString(MARGIN, 24, status)
    page.drawRightString(PAGE_WIDTH - MARGIN, 24, f"{number} / 2")


def main() -> None:
    """Create exactly two slides; JSON stays the editable source of truth."""
    fonts = ROOT / "docs/fonts"
    pdfmetrics.registerFont(TTFont("ProjectSans", str(fonts / "LiberationSans-Regular.ttf")))
    pdfmetrics.registerFont(TTFont("ProjectSans-Bold", str(fonts / "LiberationSans-Bold.ttf")))
    content = json.loads((ROOT / "docs/defense_content.json").read_text())
    output = ROOT / "docs/DEFENSE_SLIDES_DRAFT.pdf"
    page = canvas.Canvas(str(output), pagesize=landscape(A4))
    page.setTitle("DSP 2 - Defense submission draft")
    heading(page, "Features still awaiting live acceptance", 1, content["status_note"])
    y = paragraph(page, content["local_evidence"], MARGIN, 430, PAGE_WIDTH - 2 * MARGIN)
    for item in content["pending_features"]:
        y -= 24
        page.setFillColor(TEAL)
        page.circle(MARGIN + 5, y - 10, 4, fill=1, stroke=0)
        y = paragraph(page, item, MARGIN + 24, y, PAGE_WIDTH - 2 * MARGIN - 24)
    if y < 70:
        raise ValueError("Slide 1 content is too long; shorten the JSON text")
    page.showPage()
    heading(page, "Who does what - Defense 2", 2, content["status_note"])
    y = paragraph(page, content["ownership_label"], MARGIN, 435, PAGE_WIDTH - 2 * MARGIN, SMALL)
    for owner in content["owners"]:
        y -= 24
        page.setFillColor(TEAL)
        page.setFont("ProjectSans-Bold", 18)
        page.drawString(MARGIN, y - 18, owner["name"])
        bottom = paragraph(page, owner["role"], MARGIN + 130, y, PAGE_WIDTH - 2 * MARGIN - 130)
        y = min(y - 45, bottom)
    if y < 90:
        raise ValueError("Slide 2 content is too long; shorten the JSON text")
    paragraph(
        page,
        "Every member prepares Docker and Airflow Q&A.",
        MARGIN,
        80,
        PAGE_WIDTH - 2 * MARGIN,
        SMALL,
    )
    page.save()
    print(output)


if __name__ == "__main__":
    main()
