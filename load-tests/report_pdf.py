"""Lay out the local benchmark and database-design PDFs from verified evidence."""

import argparse
from pathlib import Path
import re
from urllib.parse import quote
from xml.sax.saxutils import escape, quoteattr, unescape

from PIL import Image as PILImage
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import (
    Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle,
)

BLUE = colors.HexColor("#225B87")
INK = colors.HexColor("#182E3F")
GRAY = colors.HexColor("#506372")
LINE = colors.HexColor("#CFDCE4")
TINT = colors.HexColor("#ECF3F8")
STYLE = {
    "title": ParagraphStyle("title", fontName="Helvetica-Bold", fontSize=25, leading=28,
                            textColor=INK, spaceAfter=14, keepWithNext=True),
    "heading": ParagraphStyle("heading", fontName="Helvetica-Bold", fontSize=15, leading=18,
                              textColor=BLUE, spaceBefore=12, spaceAfter=6, keepWithNext=True),
    "section": ParagraphStyle("section", fontName="Helvetica-Bold", fontSize=11.5, leading=14,
                              textColor=INK, spaceBefore=10, spaceAfter=5, keepWithNext=True),
    "body": ParagraphStyle("body", fontName="Helvetica", fontSize=10, leading=14, textColor=INK, spaceAfter=8),
    "list": ParagraphStyle("list", fontName="Helvetica", fontSize=9.5, leading=13, textColor=INK,
                           leftIndent=12, firstLineIndent=-9, spaceAfter=6),
    "cell": ParagraphStyle("cell", fontName="Helvetica", fontSize=8.5, leading=11, textColor=INK),
    "header": ParagraphStyle("header", fontName="Helvetica-Bold", fontSize=8.5, leading=11, textColor=INK),
    "caption": ParagraphStyle("caption", fontName="Helvetica", fontSize=8.5, leading=11, textColor=GRAY,
                              spaceBefore=4, spaceAfter=10),
}
WIDTH = 516
ROOT = Path(__file__).resolve().parents[1]
MARKDOWN_LINK = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")


def markup(text):
    text = escape(text)

    def link(match):
        label, destination = match.groups()
        if not destination.startswith("https://"):
            return label
        return f'<link href={quoteattr(unescape(destination))} color="#225B87"><u>{label}</u></link>'

    text = MARKDOWN_LINK.sub(link, text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"`([^`]+)`", r"<font name='Courier'>\1</font>", text)
    return text


def paragraph(text, kind="body"):
    return Paragraph(markup(text), STYLE[kind])


def table(data):
    maximum = max(len(row) for row in data)
    assert all(len(row) == maximum for row in data)
    widths = [WIDTH / maximum] * maximum
    if maximum == 2:
        widths = [WIDTH * .25, WIDTH * .75]
    if maximum >= 5:
        widths = [WIDTH * .2] + [WIDTH * .8 / (maximum - 1)] * (maximum - 1)
    result = Table([[paragraph(cell, "header" if index == 0 else "cell") for cell in row]
                    for index, row in enumerate(data)], colWidths=widths, repeatRows=1, hAlign="LEFT")
    result.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), TINT),
        ("LINEBELOW", (0, 0), (-1, 0), .8, BLUE),
        ("LINEBELOW", (0, -1), (-1, -1), .6, LINE),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F5F8FA")]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 6),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
    ]))
    return result


def image(path, max_height=508):
    with PILImage.open(path) as picture:
        width, height = picture.size
    scale = min(WIDTH / width, max_height / height)
    return Image(str(path), width * scale, height * scale)


def github_links(text, source, repository, ref):
    if not repository:
        return text

    def resolve(match):
        label, destination = match.groups()
        if "://" in destination:
            return match[0]
        path, separator, anchor = destination.partition("#")
        target = (source.parent / path).resolve()
        relative = target.relative_to(ROOT).as_posix()
        if not target.exists():
            raise FileNotFoundError(target)
        route = "tree" if target.is_dir() else "blob"
        url = f"{repository.rstrip('/')}/{route}/{quote(ref, safe='')}/{quote(relative)}"
        return f"[{label}]({url + separator + anchor})"

    return MARKDOWN_LINK.sub(resolve, text)


def flows(source, repository, ref):
    elements = []
    blocks = source.read_text().splitlines()
    index = 0
    while index < len(blocks):
        line = blocks[index].strip()
        index += 1
        if not line:
            continue
        if line == "<!-- page -->":
            elements.append(PageBreak())
        elif line.startswith("# "):
            elements.append(paragraph(line[2:], "title"))
        elif line.startswith("## "):
            elements.append(paragraph(line[3:], "heading"))
        elif line.startswith("### "):
            elements.append(paragraph(line[4:], "section"))
        elif line.startswith("|"):
            raw_rows = [line]
            while index < len(blocks) and blocks[index].startswith("|"):
                raw_rows.append(blocks[index])
                index += 1
            rows = [[cell.strip() for cell in row.strip("|").split("|")] for row in raw_rows
                    if not re.fullmatch(r"[|:\- ]+", row)]
            elements.extend([table(rows), Spacer(1, 10)])
        elif line.startswith("!["):
            figure = re.fullmatch(r"!\[([^\]]+)\]\(([^)]+)\)", line)
            if not figure:
                raise ValueError(line)
            elements.append(KeepTogether([image((source.parent / figure[2]).resolve()),
                                          paragraph(figure[1], "caption")]))
        elif line.startswith("- "):
            elements.append(paragraph(github_links(line, source, repository, ref), "list"))
        else:
            elements.append(paragraph(github_links(line, source, repository, ref)))
    return elements


def create(source, output, label, repository, ref):
    doc = SimpleDocTemplate(str(output), pagesize=letter, leftMargin=48, rightMargin=48,
                            topMargin=54, bottomMargin=48, title=label, author="SkiTrak / CS6650")

    def footer(canvas, layout):
        canvas.saveState()
        width, height = letter
        canvas.setStrokeColor(LINE)
        canvas.line(48, height - 39, width - 48, height - 39)
        canvas.line(48, 35, width - 48, 35)
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(GRAY)
        canvas.drawString(48, height - 31, "CS6650  /  SKITRAK  /  ASSIGNMENT 3")
        canvas.drawString(48, 22, label)
        canvas.drawRightString(width - 48, 22, str(layout.page))
        canvas.restoreState()

    doc.build(flows(source, repository, ref), onFirstPage=footer, onLaterPages=footer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("--design-only", action="store_true")
    parser.add_argument("--github-repo", help="HTTPS GitHub repository URL for PDF evidence links")
    parser.add_argument("--github-ref", default="main")
    args = parser.parse_args()
    output = ROOT / "output/pdf"
    output.mkdir(parents=True, exist_ok=True)
    create(ROOT / "architecture/A3_DATABASE_DESIGN.md", output / "A3_Database_Design.pdf", "Database design",
           args.github_repo, args.github_ref)
    if args.design_only:
        return
    create(args.session / "PERFORMANCE_REPORT.md", output / "A3_Local_Performance_Report.pdf", "Local performance report",
           args.github_repo, args.github_ref)
    from pypdf import PdfReader, PdfWriter
    writer = PdfWriter()
    design = PdfReader(output / "A3_Database_Design.pdf")
    if len(design.pages) > 2:
        raise RuntimeError("Database design exceeds the two-page rubric limit")
    writer.append(design, outline_item="Database design")
    writer.append(output / "A3_Local_Performance_Report.pdf", outline_item="Local performance report")
    writer.add_metadata({"/Title": "CS6650 Assignment 3 | SkiTrak", "/Subject": "Design and local performance evidence"})
    with (output / "CS6650_Assignment_3.pdf").open("wb") as stream:
        writer.write(stream)


if __name__ == "__main__":
    main()
