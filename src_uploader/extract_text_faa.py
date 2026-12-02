"""Extract or collect text for each FAA file discovered by setup.

Run from the project root with ``python -m src_uploader.extract_text_faa``.
"""

from __future__ import annotations

from html.parser import HTMLParser
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
from typing import Callable
import unicodedata
import zipfile
import xml.etree.ElementTree as ET

import fitz
import argparse

from src_uploader import config_faa
from src_uploader.faa_common import (
    PROJECT_ROOT,
    SUPPORTED_EXTENSIONS,
    config_path,
    connect_db,
    log_file_progress,
    log_step,
    relative_to_root,
    update_file_stage,
)


WORD_NS = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
SHEET_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
REL_NS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
PACKAGE_REL_NS = "{http://schemas.openxmlformats.org/package/2006/relationships}"
PAGE_HEADING = re.compile(r"^\s*===\s*Page\s+(\d+)\s*===\s*$", re.IGNORECASE)
PLAIN_PAGE_HEADING = re.compile(r"^\s*(?:Page|p\.)\s+(\d+)(?:\s+of\s+\d+)?\s*$", re.IGNORECASE)


def _tidy(text: str) -> str:
    text = text.replace("\u00a0", " ").replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _split_form_feed(text: str) -> list[tuple[int, str]]:
    parts = text.split("\f")
    return [(number, _tidy(value)) for number, value in enumerate(parts, start=1)]


def _docx_pages(path: Path) -> list[tuple[int, str]]:
    with zipfile.ZipFile(path) as archive:
        root = ET.fromstring(archive.read("word/document.xml"))
    pages: list[list[str]] = [[]]
    for paragraph in root.iter(f"{WORD_NS}p"):
        for node in paragraph.iter():
            if node.tag == f"{WORD_NS}t" and node.text:
                pages[-1].append(node.text)
            elif node.tag == f"{WORD_NS}tab":
                pages[-1].append("\t")
            elif node.tag in (f"{WORD_NS}br", f"{WORD_NS}lastRenderedPageBreak"):
                page_break = node.tag == f"{WORD_NS}lastRenderedPageBreak"
                if node.tag == f"{WORD_NS}br":
                    page_break = node.attrib.get(f"{WORD_NS}type") == "page"
                if page_break:
                    pages.append([])
                else:
                    pages[-1].append("\n")
        pages[-1].append("\n")
    return [(number, _tidy("".join(text))) for number, text in enumerate(pages, start=1)]


def _libreoffice_pages(path: Path) -> list[tuple[int, str]] | None:
    converter = shutil.which("libreoffice") or shutil.which("soffice")
    if not converter:
        return None
    with tempfile.TemporaryDirectory(prefix="faa-doc-") as temp_name:
        temp_dir = Path(temp_name)
        result = subprocess.run(
            [converter, "--headless", "--convert-to", "pdf", "--outdir", str(temp_dir), str(path)],
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        pdf_path = temp_dir / f"{path.stem}.pdf"
        if result.returncode == 0 and pdf_path.is_file():
            with fitz.open(pdf_path) as document:
                return [(number, _tidy(page.get_text())) for number, page in enumerate(document, start=1)]
    return None


def _external_doc_pages(path: Path) -> list[tuple[int, str]]:
    """Convert legacy Word files with an installed office converter."""
    rendered_pages = _libreoffice_pages(path)
    if rendered_pages is not None:
        return rendered_pages

    textutil = shutil.which("textutil")
    if textutil:
        result = subprocess.run(
            [textutil, "-convert", "txt", "-stdout", str(path)],
            capture_output=True,
            timeout=180,
            check=False,
        )
        if result.returncode == 0 and result.stdout:
            return _split_form_feed(result.stdout.decode("utf-8", errors="replace"))

    antiword = shutil.which("antiword")
    if antiword:
        result = subprocess.run([antiword, str(path)], capture_output=True, timeout=180, check=False)
        if result.returncode == 0 and result.stdout:
            return _split_form_feed(result.stdout.decode("utf-8", errors="replace"))

    raise RuntimeError(
        "Cannot extract .doc without LibreOffice/soffice, textutil, or antiword installed"
    )


def _validate_doc_text(pages: list[tuple[int, str]]) -> None:
    """Reject legacy Word conversions that returned binary data as text."""
    character_count = 0
    control_count = 0
    for _, text in pages:
        for character in text:
            if character in "\r\n\t\f":
                continue
            character_count += 1
            if unicodedata.category(character) == "Cc":
                control_count += 1
    if character_count == 0:
        raise ValueError("Extracted .doc contains no readable text")
    control_ratio = control_count / character_count
    if control_ratio > 0.01:
        raise ValueError(
            "Extracted .doc text contains "
            f"{control_ratio:.1%} control characters; the converter appears to have "
            "returned binary document data instead of readable text"
        )


class _PlainHTML(HTMLParser):
    BLOCK_TAGS = {
        "address", "article", "aside", "blockquote", "br", "dd", "div", "dl", "dt",
        "h1", "h2", "h3", "h4", "h5", "h6", "hr", "li", "ol", "p", "pre", "section",
        "table", "td", "th", "tr", "ul",
    }

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.ignored_depth = 0
        self.page_number = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = {name.lower(): value or "" for name, value in attrs}
        if tag in {"script", "style", "noscript"}:
            self.ignored_depth += 1
        if self.ignored_depth:
            return
        page_value = " ".join(
            attributes.get(name, "")
            for name in ("data-page", "data-page-number", "aria-label", "id", "class")
        )
        page_match = re.search(r"(?:page\s*[-_:#]?\s*)(\d+)", page_value, re.IGNORECASE)
        explicit_page = attributes.get("data-page-number", "") or attributes.get("data-page", "")
        if explicit_page.isdigit():
            self.page_number = int(explicit_page)
            self.parts.extend(("\n", f"=== Page {explicit_page} ===", "\n"))
        elif page_match and re.search(r"\bpage\b", page_value, re.IGNORECASE):
            self.page_number = int(page_match.group(1))
            self.parts.extend(("\n", f"=== Page {page_match.group(1)} ===", "\n"))
        elif re.search(r"\bpage\b", attributes.get("class", ""), re.IGNORECASE):
            self.page_number += 1
            self.parts.extend(("\n", f"=== Page {self.page_number} ===", "\n"))
        if tag in self.BLOCK_TAGS:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style", "noscript"} and self.ignored_depth:
            self.ignored_depth -= 1
        if not self.ignored_depth and tag in self.BLOCK_TAGS:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self.ignored_depth:
            self.parts.append(data)


def _markup_pages(path: Path) -> list[tuple[int, str]]:
    parser = _PlainHTML()
    parser.feed(path.read_text(encoding="utf-8", errors="replace"))
    text = "".join(parser.parts)
    pages: list[tuple[int, list[str]]] = []
    current_number: int | None = None
    current_text: list[str] = []
    found_marker = False
    for line in text.splitlines():
        heading = PAGE_HEADING.match(line) or PLAIN_PAGE_HEADING.match(line)
        if heading:
            found_marker = True
            if current_number is not None:
                pages.append((current_number, current_text))
            current_number = int(heading.group(1))
            current_text = []
        else:
            current_text.append(line)
    if current_number is not None:
        pages.append((current_number, current_text))
    if found_marker:
        return [(number, _tidy("\n".join(lines))) for number, lines in pages]
    return [(1, _tidy(text))]


def _xlsx_pages(path: Path, rows_per_page: int) -> list[tuple[int, str]]:
    if rows_per_page < 1:
        raise ValueError("XLSX_PAGE_SIZE must be at least 1")
    with zipfile.ZipFile(path) as archive:
        names = set(archive.namelist())
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in names:
            shared_root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            shared_strings = [
                "".join(node.text or "" for node in item.iter(f"{SHEET_NS}t"))
                for item in shared_root.findall(f"{SHEET_NS}si")
            ]

        workbook = ET.fromstring(archive.read("xl/workbook.xml"))
        rels_root = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        relationships = {
            rel.attrib["Id"]: rel.attrib["Target"]
            for rel in rels_root.findall(f"{PACKAGE_REL_NS}Relationship")
        }
        sheets: list[tuple[str, str]] = []
        for sheet in workbook.findall(f".//{SHEET_NS}sheet"):
            rel_id = sheet.attrib.get(f"{REL_NS}id", "")
            target = relationships.get(rel_id)
            if not target:
                continue
            if target.startswith("/"):
                member = target.lstrip("/")
            else:
                member = str(Path("xl") / target)
            member = member.replace("\\", "/")
            normalized: list[str] = []
            for part in member.split("/"):
                if part == "..":
                    if normalized:
                        normalized.pop()
                elif part != ".":
                    normalized.append(part)
            sheets.append((sheet.attrib.get("name", "Sheet"), "/".join(normalized)))

        row_groups: list[list[str]] = []
        for sheet_name, member in sheets:
            if member not in names:
                continue
            sheet_root = ET.fromstring(archive.read(member))
            for row in sheet_root.findall(f".//{SHEET_NS}sheetData/{SHEET_NS}row"):
                row_number = row.attrib.get("r", "")
                values: list[str] = []
                for cell in row.findall(f"{SHEET_NS}c"):
                    cell_type = cell.attrib.get("t", "")
                    if cell_type == "inlineStr":
                        value = "".join(node.text or "" for node in cell.iter(f"{SHEET_NS}t"))
                    else:
                        value_node = cell.find(f"{SHEET_NS}v")
                        value = value_node.text if value_node is not None and value_node.text else ""
                        if cell_type == "s" and value:
                            try:
                                value = shared_strings[int(value)]
                            except (ValueError, IndexError):
                                pass
                        elif cell_type == "b":
                            value = "TRUE" if value == "1" else "FALSE"
                    if value:
                        values.append(value)
                row_groups.append([f"Sheet {sheet_name}, row {row_number}: " + " | ".join(values)])

    pages: list[tuple[int, str]] = []
    for offset in range(0, len(row_groups), rows_per_page):
        page_number = len(pages) + 1
        lines = [line for group in row_groups[offset:offset + rows_per_page] for line in group]
        pages.append((page_number, _tidy("\n".join(lines))))
    return pages or [(1, "")]


def _format_output(filename: str, pages: list[tuple[int, str]]) -> str:
    output = [filename]
    for number, text in pages:
        output.extend((f"=== Page {number} ===", text, ""))
    return "\n".join(output).rstrip() + "\n"


def validate_source_file(source: Path) -> None:
    """Reject files whose container or required document structure is corrupt."""
    if not source.is_file():
        raise FileNotFoundError(f"Input file does not exist: {source}")
    extension = source.suffix.lower()
    if extension == ".pdf":
        with fitz.open(source) as document:
            if document.page_count < 1:
                raise ValueError("Corrupt PDF: it contains no readable pages")
            if getattr(document, "is_repaired", False):
                raise ValueError("Corrupt PDF: PyMuPDF had to repair the file")
    elif extension in {".docx", ".xlsx"} or (
        extension == ".doc" and zipfile.is_zipfile(source)
    ):
        try:
            with zipfile.ZipFile(source) as archive:
                corrupt_member = archive.testzip()
                if corrupt_member:
                    raise ValueError(f"Corrupt Office archive member: {corrupt_member}")
                members = set(archive.namelist())
                required = "xl/workbook.xml" if extension == ".xlsx" else "word/document.xml"
                if required not in members:
                    raise ValueError(f"Corrupt Office file: missing {required}")
                ET.fromstring(archive.read(required))
        except (zipfile.BadZipFile, ET.ParseError) as exc:
            raise ValueError(f"Corrupt {extension} file: {exc}") from exc
    elif extension == ".doc":
        with source.open("rb") as file_handle:
            signature = file_handle.read(8)
        if signature != bytes.fromhex("D0CF11E0A1B11AE1"):
            raise ValueError("Corrupt .doc file: invalid OLE document signature")
        file_command = shutil.which("file")
        if file_command:
            result = subprocess.run(
                [file_command, "-b", str(source)],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            description = result.stdout.strip()
            lower_description = description.lower()
            corruption_markers = ("can't read sat", "cannot read sat", "corrupt", "truncated")
            if result.returncode != 0 or any(marker in lower_description for marker in corruption_markers):
                raise ValueError(f"Corrupt .doc file: {description or result.stderr.strip()}")
    elif extension == ".xml":
        try:
            ET.parse(source)
        except ET.ParseError as exc:
            raise ValueError(f"Corrupt XML file: {exc}") from exc


def extract_file(
    source: Path,
    txt_path: Path,
    report_step: Callable[[str], None] | None = None,
) -> None:
    report = report_step or (lambda _message: None)
    extension = source.suffix.lower()
    if extension not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"Unsupported file type: {extension or '[no extension]'}")
    if extension == ".pdf":
        report(f"Checking existing text file {txt_path}")
        if not txt_path.is_file():
            raise FileNotFoundError(f"Corresponding pre-extracted text file is missing: {txt_path}")
        report("Using the existing PDF text without changing it")
        return  # PDF text is already present in InputTXT; leave it untouched.
    elif extension == ".docx":
        report("Extracting DOCX text and page breaks")
        pages = _libreoffice_pages(source) or _docx_pages(source)
    elif extension == ".doc":
        # Some FAA downloads are OOXML/DOCX files named with a .doc suffix.
        report("Extracting legacy Word text and page breaks")
        pages = (
            (_libreoffice_pages(source) or _docx_pages(source))
            if zipfile.is_zipfile(source)
            else _external_doc_pages(source)
        )
    elif extension in {".htm", ".html", ".xml"}:
        report(f"Removing markup from {extension} content")
        pages = _markup_pages(source)
    elif extension == ".xlsx":
        report("Extracting spreadsheet rows and grouping them into pages")
        pages = _xlsx_pages(source, config_faa.XLSX_PAGE_SIZE)
    else:
        raise ValueError(f"No extractor configured for {extension}")
    if extension == ".doc":
        _validate_doc_text(pages)
    report(f"Writing {len(pages)} page(s) to {txt_path}")
    txt_path.parent.mkdir(parents=True, exist_ok=True)
    txt_path.write_text(_format_output(source.name, pages), encoding="utf-8")


def run_extraction(rebuild: bool = False, only_file: str | None = None) -> tuple[int, int]:
    input_root = config_path("INPUT_FOLDER")
    txt_root = config_path("TXT_FOLDER")
    connection = connect_db()
    succeeded = failed = 0
    try:
        all_rows = connection.execute(
            "SELECT * FROM files WHERE setup_status = 'succeeded' AND source_path <> '' ORDER BY id"
        ).fetchall()
        rows = [
            row
            for row in all_rows
            if config_faa.DOCUMENT_TYPES.get(row["document_type"], False)
        ]
        if only_file:
            requested = Path(only_file)
            rows = [
                row
                for row in rows
                if Path(row["source_path"]) == requested
                or Path(row["source_path"]).name == requested.name
            ]
            if not rows:
                print(f"[extract] No matched database row for {only_file}")
                return 0, 0
        total = len(rows)
        for file_number, row in enumerate(rows, start=1):
            log_file_progress("extract", file_number, total, row["source_path"])
            source = Path(row["source_path"])
            if not source.is_absolute():
                source = PROJECT_ROOT / source
            existing_txt = Path(row["txt_path"]) if row["txt_path"] else None
            try:
                log_step("extract", 1, 4, "Validate source file integrity")
                validate_source_file(source)
                if (
                    not rebuild
                    and row["extract_status"] == "succeeded"
                    and existing_txt is not None
                    and (existing_txt if existing_txt.is_absolute() else PROJECT_ROOT / existing_txt).is_file()
                ):
                    print("[extract]   Skipped: extraction is complete and the source passed validation", flush=True)
                    continue
                relative = source.relative_to(input_root)
                txt_path = (txt_root / relative).with_suffix(".txt")
                log_step("extract", 2, 4, f"Process {source.suffix.lower()} file")
                extract_file(
                    source,
                    txt_path,
                    report_step=lambda message: print(f"[extract]      {message}", flush=True),
                )
                log_step("extract", 3, 4, "Record extraction success and reset embedding state")
                update_file_stage(
                    connection,
                    row["id"],
                    "extract_status",
                    "extract_error",
                    "succeeded",
                    txt_path=relative_to_root(txt_path),
                    vector_path=None,
                    chunk_count=None,
                    chunk_limit_exceeded=0,
                )
                connection.execute(
                    "UPDATE files SET embed_status = 'pending', embed_error = NULL WHERE id = ?",
                    (row["id"],),
                )
                log_step("extract", 4, 4, "Extraction stage saved")
                succeeded += 1
            except Exception as exc:
                update_file_stage(
                    connection,
                    row["id"],
                    "extract_status",
                    "extract_error",
                    "failed",
                    str(exc),
                    txt_path=None,
                    chunk_count=None,
                    chunk_limit_exceeded=0,
                )
                connection.execute(
                    "UPDATE files SET embed_status = 'skipped', embed_error = ?, vector_path = NULL WHERE id = ?",
                    (f"Skipped because extraction failed: {exc}", row["id"]),
                )
                print(f"[extract] ERROR {row['source_path']}: {exc}")
                failed += 1
            connection.commit()
    finally:
        connection.close()
    print(f"[extract] Extracted {succeeded} files; failed {failed}.")
    return succeeded, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rebuild", action="store_true", help="re-extract all matched FAA files")
    parser.add_argument("--file", help="process one source path or filename from INPUT_FOLDER")
    args = parser.parse_args()
    run_extraction(rebuild=args.rebuild, only_file=args.file)
