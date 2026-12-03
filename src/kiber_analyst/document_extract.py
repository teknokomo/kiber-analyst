"""Bounded text extraction for managed TXT, Markdown, PDF, and DOCX sources."""

from __future__ import annotations

import codecs
import hashlib
import importlib.metadata
import json
import os
import re
import stat
import uuid
import xml.etree.ElementTree as ET
import zipfile
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator

MAX_DOCUMENT_BYTES = 4_000_000_000
MAX_SEGMENT_CHARS = 4_000
MAX_READ_BYTES = 64 * 1024
MAX_SETEXT_LOOKAHEAD_BYTES = 1024 * 1024
MAX_MARKDOWN_LANGUAGE_CHARS = 64
MAX_MARKDOWN_SECTION_DEPTH = 6
# A Setext title starts with one bounded read line followed by bounded lookahead.
MAX_MARKDOWN_SECTION_TITLE_CHARS = MAX_READ_BYTES + MAX_SETEXT_LOOKAHEAD_BYTES
MAX_DOCX_ENTRIES = 10_000
MAX_DOCX_EXPANDED_BYTES = 512 * 1024 * 1024
MAX_DOCX_MEMBER_BYTES = 256 * 1024 * 1024
MAX_DOCX_COMPRESSION_RATIO = 200
MAX_EXTRACTED_TEXT_BYTES = 512 * 1024 * 1024
MAX_INCOMPLETE_SAMPLES = 100
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
MARKDOWN_LANGUAGE_RE = re.compile(
    r"(?:[A-Za-z0-9][A-Za-z0-9._+#-]*"
    r"|\{\.?[A-Za-z0-9][A-Za-z0-9._+#-]*\}"
    r"|[A-Za-z0-9][A-Za-z0-9._+-]*/[A-Za-z0-9][A-Za-z0-9._+-]*)\Z"
)

MEDIA_TYPES = {
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".markdown": "text/markdown",
    ".pdf": "application/pdf",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
}


class DocumentExtractionError(ValueError):
    """Safe, stable error from document validation or extraction."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class _Block:
    text: str
    locator: dict[str, Any]


def _package_version(distribution: str) -> str:
    try:
        return importlib.metadata.version(distribution)
    except importlib.metadata.PackageNotFoundError:
        return "unavailable"


def _sha256_fd(descriptor: int) -> str:
    digest = hashlib.sha256()
    os.lseek(descriptor, 0, os.SEEK_SET)
    while True:
        chunk = os.read(descriptor, MAX_READ_BYTES)
        if not chunk:
            break
        digest.update(chunk)
    return digest.hexdigest()


def _stable_open(path: Path, *, source_fd: int | None = None) -> tuple[int, os.stat_result]:
    if source_fd is not None:
        try:
            descriptor = os.dup(source_fd)
            opened = os.fstat(descriptor)
        except OSError as exc:
            if "descriptor" in locals():
                os.close(descriptor)
            raise DocumentExtractionError("UNSAFE_FILE", "Input file cannot be opened safely") from exc
        if not stat.S_ISREG(opened.st_mode):
            os.close(descriptor)
            raise DocumentExtractionError("UNSAFE_FILE", "Input must be a regular file")
        return descriptor, opened
    descriptor: int | None = None
    try:
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode):
            raise DocumentExtractionError("UNSAFE_FILE", "Input must be a regular file")
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        after = os.fstat(descriptor)
    except DocumentExtractionError:
        if descriptor is not None:
            os.close(descriptor)
        raise
    except (OSError, RuntimeError) as exc:
        if descriptor is not None:
            os.close(descriptor)
        raise DocumentExtractionError("UNSAFE_FILE", "Input file cannot be opened safely") from exc
    if (
        not stat.S_ISREG(after.st_mode)
        or (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino)
    ):
        os.close(descriptor)
        raise DocumentExtractionError("UNSAFE_FILE", "Input file changed while opening")
    return descriptor, after


def _verify_unchanged(descriptor: int, initial: os.stat_result, expected_hash: str) -> None:
    try:
        current = os.fstat(descriptor)
        actual_hash = _sha256_fd(descriptor)
    except OSError as exc:
        raise DocumentExtractionError("SOURCE_UNREADABLE", "Input file could not be verified") from exc
    if (
        (initial.st_dev, initial.st_ino, initial.st_size)
        != (current.st_dev, current.st_ino, current.st_size)
        or initial.st_mtime_ns != current.st_mtime_ns
        or initial.st_ctime_ns != current.st_ctime_ns
        or actual_hash != expected_hash
    ):
        raise DocumentExtractionError("SOURCE_CHANGED", "Input changed during extraction")


def _text_blocks(stream: BinaryIO) -> Iterator[_Block]:
    decoder = codecs.getincrementaldecoder("utf-8-sig")("strict")
    offset = 0
    line = 1
    while True:
        raw = stream.read(MAX_READ_BYTES)
        final = not raw
        try:
            decoded = decoder.decode(raw, final=final)
        except UnicodeDecodeError as exc:
            raise DocumentExtractionError("INVALID_UTF8", "Text input is not valid UTF-8") from exc
        if "\x00" in decoded:
            raise DocumentExtractionError("INVALID_TEXT_CONTENT", "Text input contains a NUL byte")
        start = 0
        while start < len(decoded):
            end = min(start + MAX_SEGMENT_CHARS, len(decoded))
            value = decoded[start:end]
            line_end = line + value.count("\n")
            yield _Block(
                value,
                {"kind": "text", "start": offset, "end": offset + len(value),
                 "line_start": line, "line_end": line_end},
            )
            offset += len(value)
            line = line_end
            start = end
        if final:
            break


def _markdown_blocks(stream: BinaryIO) -> Iterator[_Block]:
    """Stream Markdown blocks with section-aware locators, including empty headings."""
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    heading_path: list[tuple[int, str]] = []
    line_number = 1
    byte_offset = 0
    block_number = 0
    paragraph_id: int | None = None
    paragraph_offset = 0
    list_id: int | None = None
    table_id: int | None = None
    table_row = 0
    code_id: int | None = None
    code_fence: tuple[str, int] | None = None
    current_line: dict[str, Any] | None = None
    line_start = True
    first_chunk = True
    pending_raws: deque[bytes] = deque()

    heading_re = re.compile(r"^ {0,3}#{1,6}(?:[ \t]+|$).*$")
    list_re = re.compile(r"^ {0,3}(?:[-+*][ \t]+|[0-9]{1,9}[.)][ \t]+).*$")
    fence_re = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
    table_re = re.compile(r"^ {0,3}.*\|.*$")
    setext_re = re.compile(rb" {0,3}(=+|-+)[ \t]*(?:\r?\n)?\Z")

    while True:
        raw = pending_raws.popleft() if pending_raws else stream.readline(MAX_READ_BYTES)
        final = not raw
        raw_start = byte_offset
        pending_bytes = len(decoder.getstate()[0])
        bom_bytes = 0
        if raw and first_chunk and raw.startswith(b"\xef\xbb\xbf"):
            bom_bytes = 3
        decoded_input = raw[bom_bytes:]
        try:
            decoded = decoder.decode(decoded_input, final=final)
        except UnicodeDecodeError as exc:
            raise DocumentExtractionError("INVALID_UTF8", "Markdown input is not valid UTF-8") from exc
        decoded_byte_start = raw_start + bom_bytes - pending_bytes
        byte_offset += len(raw)
        if raw:
            first_chunk = False
        is_complete_line = final or raw.endswith(b"\n")
        current_line_end = line_number
        extra_line_count = 0

        if line_start and decoded:
            line_value = decoded.rstrip("\r\n")
            if "\x00" in decoded:
                raise DocumentExtractionError("INVALID_TEXT_CONTENT", "Markdown contains a NUL byte")
            is_setext = False
            if (code_fence is None and paragraph_id is None and is_complete_line
                    and line_value.strip()
                    and not heading_re.match(line_value) and not list_re.match(line_value)
                    and not fence_re.match(line_value)
                    and not (table_re.match(line_value) and line_value.count("|") >= 2)):
                probe_raws: list[bytes] = []
                probe_size = 0
                underline_raw: bytes | None = None
                setext_match = None
                next_raw = stream.readline(MAX_READ_BYTES)
                while next_raw:
                    probe_raws.append(next_raw)
                    probe_size += len(next_raw)
                    complete_next_line = next_raw.endswith(b"\n") or len(next_raw) < MAX_READ_BYTES
                    candidate_underline = (
                        setext_re.fullmatch(next_raw) if complete_next_line else None
                    )
                    if candidate_underline is not None:
                        underline_raw = probe_raws.pop()
                        setext_match = candidate_underline
                        break
                    if probe_size > MAX_SETEXT_LOOKAHEAD_BYTES or not complete_next_line:
                        break
                    try:
                        next_value = next_raw.decode("utf-8").rstrip("\r\n")
                    except UnicodeDecodeError as exc:
                        raise DocumentExtractionError(
                            "INVALID_UTF8", "Markdown input is not valid UTF-8",
                        ) from exc
                    if (not next_value.strip() or heading_re.match(next_value)
                            or list_re.match(next_value) or fence_re.match(next_value)
                            or (table_re.match(next_value) and next_value.count("|") >= 2)):
                        break
                    next_raw = stream.readline(MAX_READ_BYTES)

                if setext_match is not None and underline_raw is not None:
                    continuation: list[str] = []
                    for buffered in probe_raws:
                        try:
                            continuation.append(decoder.decode(buffered, final=False))
                        except UnicodeDecodeError as exc:
                            raise DocumentExtractionError(
                                "INVALID_UTF8", "Markdown input is not valid UTF-8",
                            ) from exc
                        byte_offset += len(buffered)
                    decoded += "".join(continuation)
                    try:
                        decoder.decode(underline_raw, final=False)
                    except UnicodeDecodeError as exc:
                        raise DocumentExtractionError(
                            "INVALID_UTF8", "Markdown input is not valid UTF-8",
                        ) from exc
                    byte_offset += len(underline_raw)
                    extra_line_count = len(probe_raws) + 1
                    current_line_end = line_number + len(probe_raws)
                    heading_level = 1 if setext_match.group(1).startswith(b"=") else 2
                    heading_title = decoded.strip()
                    if len(heading_title) > MAX_MARKDOWN_SECTION_TITLE_CHARS:
                        raise DocumentExtractionError(
                            "MARKDOWN_SECTION_TOO_LARGE", "Markdown section title exceeds its limit",
                        )
                    heading_path = [
                        (level, title) for level, title in heading_path
                        if level < heading_level
                    ]
                    heading_path.append((heading_level, heading_title))
                    is_setext = True
                else:
                    pending_raws.extend(probe_raws)
            if code_fence is not None:
                kind = "markdown_code"
                line_code_fence = code_fence[0]
                match = re.match(r"^ {0,3}(`{3,}|~{3,})[ \t]*$", line_value)
                closes_code = bool(
                    match and match.group(1)[0] == code_fence[0]
                    and len(match.group(1)) >= code_fence[1]
                )
                if closes_code:
                    code_fence = None
            else:
                fence = fence_re.match(line_value)
                closes_code = False
                if fence:
                    kind = "markdown_code"
                    marker = fence.group(1)
                    code_fence = (marker[0], len(marker))
                    line_code_fence = code_fence[0]
                    paragraph_id = list_id = table_id = None
                    code_id = None
                elif is_setext:
                    kind = "markdown_heading"
                    line_code_fence = None
                    paragraph_id = list_id = table_id = code_id = None
                elif heading_re.match(line_value):
                    hashes = len(line_value.lstrip(" ").split(None, 1)[0])
                    title = line_value.lstrip(" ")[hashes:].strip().rstrip("#").strip()
                    if len(title) > MAX_MARKDOWN_SECTION_TITLE_CHARS:
                        raise DocumentExtractionError(
                            "MARKDOWN_SECTION_TOO_LARGE", "Markdown section title exceeds its limit",
                        )
                    heading_path = [(level, text) for level, text in heading_path if level < hashes]
                    heading_path.append((hashes, title))
                    kind = "markdown_heading"
                    line_code_fence = None
                    paragraph_id = list_id = table_id = code_id = None
                elif not line_value.strip():
                    kind = "markdown_blank"
                    line_code_fence = None
                    paragraph_id = list_id = table_id = code_id = None
                elif list_re.match(line_value):
                    kind = "markdown_list"
                    line_code_fence = None
                    paragraph_id = table_id = code_id = None
                    block_number += 1
                    list_id = block_number
                elif table_re.match(line_value) and line_value.count("|") >= 2:
                    kind = "markdown_table"
                    line_code_fence = None
                    paragraph_id = list_id = code_id = None
                    if table_id is None:
                        block_number += 1
                        table_id = block_number
                        table_row = 0
                    table_row += 1
                else:
                    kind = "markdown_paragraph"
                    line_code_fence = None
                    list_id = table_id = code_id = None
                    if paragraph_id is None:
                        block_number += 1
                        paragraph_id = block_number
                        paragraph_offset = 0
            if kind == "markdown_heading":
                block_number += 1
                block_id = block_number
            elif kind == "markdown_blank":
                block_number += 1
                block_id = block_number
            elif kind == "markdown_code":
                if code_id is None:
                    block_number += 1
                    code_id = block_number
                block_id = code_id
            elif kind == "markdown_list":
                block_id = list_id
            elif kind == "markdown_table":
                block_id = table_id
            else:
                block_id = paragraph_id
            code_language = None
            if kind == "markdown_code":
                fence_match = fence_re.match(line_value)
                info = fence_match.group(2).strip() if fence_match else ""
                language = info.split(maxsplit=1)[0] if info else None
                if (language is not None
                        and len(language) <= MAX_MARKDOWN_LANGUAGE_CHARS
                        and MARKDOWN_LANGUAGE_RE.fullmatch(language)):
                    code_language = language
            current_line = {
                "kind": kind,
                "block": block_id,
                "section_path": [title for _level, title in heading_path],
                "line_start": line_number,
                "line_char_offset": 0,
                "byte_start": decoded_byte_start,
                "table_row": table_row,
                "code_fence": line_code_fence,
                "code_language": code_language,
            }
            line_start = False
        if final and not decoded:
            break
        if decoded:
            if "\x00" in decoded:
                raise DocumentExtractionError("INVALID_TEXT_CONTENT", "Markdown contains a NUL byte")
            if current_line is None:
                current_line = {
                    "kind": "markdown_paragraph", "block": block_number + 1,
                    "section_path": [title for _level, title in heading_path],
                    "line_start": line_number, "line_char_offset": 0,
                    "byte_start": decoded_byte_start, "table_row": 0,
                    "code_fence": None, "code_language": None,
                }
            for start in range(0, len(decoded), MAX_SEGMENT_CHARS):
                end = min(start + MAX_SEGMENT_CHARS, len(decoded))
                value = decoded[start:end]
                kind = current_line["kind"]
                locator: dict[str, Any] = {
                    "kind": kind,
                    "block": current_line["block"],
                    "line_start": current_line["line_start"],
                    "line_end": current_line_end,
                    "start": current_line["line_char_offset"] + start,
                    "end": current_line["line_char_offset"] + end,
                    "byte_start": decoded_byte_start + len(decoded[:start].encode("utf-8")),
                    "byte_end": decoded_byte_start + len(decoded[:end].encode("utf-8")),
                    "section_path": current_line["section_path"],
                }
                if kind == "markdown_table":
                    locator["row"] = current_line["table_row"]
                if kind == "markdown_code":
                    locator["fence"] = current_line["code_fence"]
                    if current_line["code_language"]:
                        locator["language"] = current_line["code_language"]
                yield _Block(value, locator)
            current_line["line_char_offset"] += len(decoded)
        if is_complete_line:
            if current_line and current_line["kind"] == "markdown_paragraph":
                paragraph_offset += current_line["line_char_offset"]
            line_number += 1 + extra_line_count
            line_start = True
            current_line = None
        if final:
            break


def _pdf_blocks(stream: BinaryIO, incomplete: list[dict[str, Any]]) -> Iterator[_Block]:
    try:
        from pypdf import PdfReader
    except ImportError as exc:
        raise DocumentExtractionError("PARSER_UNAVAILABLE", "Install the documents extra for PDF") from exc
    try:
        reader = PdfReader(
            stream,
            strict=False,
            root_object_recovery_limit=10_000,
            xref_stream_maximum_entries=2_000_000,
        )
        if reader.is_encrypted:
            raise DocumentExtractionError("ENCRYPTED_PDF", "Encrypted PDFs are not extracted")
        if len(reader.pages) > 100_000:
            raise DocumentExtractionError("PDF_PAGE_LIMIT", "PDF has too many pages")
        for page_number, page in enumerate(reader.pages, start=1):
            try:
                text = page.extract_text() or ""
            except Exception:  # parser errors must not expose document content
                incomplete.append({"reason": "page_extract_failed", "page": page_number})
                yield _Block("", {"kind": "pdf_page", "page": page_number})
                continue
            if not text.strip():
                incomplete.append({"reason": "no_text_layer", "page": page_number})
            for start in range(0, len(text), MAX_SEGMENT_CHARS):
                end = min(start + MAX_SEGMENT_CHARS, len(text))
                yield _Block(
                    text[start:end],
                    {"kind": "pdf_page", "page": page_number,
                     "start": start, "end": end, "extraction": "text_layer"},
                )
            if not text:
                yield _Block("", {"kind": "pdf_page", "page": page_number,
                                   "start": 0, "end": 0, "extraction": "text_layer"})
    except DocumentExtractionError:
        raise
    except Exception as exc:
        raise DocumentExtractionError("PDF_PARSE_FAILED", "PDF could not be parsed") from exc


def _docx_zip_warnings(stream: BinaryIO) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    try:
        stream.seek(0)
        with zipfile.ZipFile(stream) as archive:
            infos = archive.infolist()
            if len(infos) > MAX_DOCX_ENTRIES:
                raise DocumentExtractionError("DOCX_ENTRY_LIMIT", "DOCX contains too many entries")
            expanded = 0
            for info in infos:
                if info.file_size > MAX_DOCX_MEMBER_BYTES:
                    raise DocumentExtractionError("DOCX_EXPANSION_LIMIT", "DOCX member is too large")
                expanded += info.file_size
                if expanded > MAX_DOCX_EXPANDED_BYTES:
                    raise DocumentExtractionError("DOCX_EXPANSION_LIMIT", "DOCX expands beyond the limit")
                if info.file_size and (
                    info.compress_size == 0
                    or info.file_size > info.compress_size * MAX_DOCX_COMPRESSION_RATIO
                ):
                    raise DocumentExtractionError("DOCX_COMPRESSION_RATIO", "DOCX compression ratio is unsafe")
            names = {info.filename for info in infos}
            if "[Content_Types].xml" not in names or "word/document.xml" not in names:
                raise DocumentExtractionError("INVALID_DOCX", "DOCX package is incomplete")
            if "word/footnotes.xml" in names:
                result.append({"reason": "footnotes_not_extracted"})
            if "word/endnotes.xml" in names:
                result.append({"reason": "endnotes_not_extracted"})
            if "word/comments.xml" in names:
                result.append({"reason": "comments_not_extracted"})
            if any(re.fullmatch(r"word/header[^/]*\.xml", name) for name in names):
                result.append({"reason": "headers_not_extracted"})
            if any(re.fullmatch(r"word/footer[^/]*\.xml", name) for name in names):
                result.append({"reason": "footers_not_extracted"})
            if any(name.startswith("word/media/") for name in names):
                result.append({"reason": "embedded_media_not_extracted"})
            if any(name.startswith("word/embeddings/") for name in names):
                result.append({"reason": "embedded_objects_not_extracted"})
            if any(name.startswith(("word/charts/", "word/diagrams/")) for name in names):
                result.append({"reason": "embedded_graphics_not_extracted"})
            word_ns = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
            used_styles: set[str] = set()
            has_tracked_changes = False
            has_hyperlinks = False
            has_list_numbering = False
            has_custom_xml = False
            has_content_controls = False
            with archive.open("word/document.xml") as document_xml:
                for event, element in ET.iterparse(document_xml, events=("start", "end")):
                    if event == "start":
                        if element.tag == f"{word_ns}pStyle":
                            style_id = element.attrib.get(f"{word_ns}val")
                            if style_id:
                                used_styles.add(style_id)
                        elif element.tag in {f"{word_ns}ins", f"{word_ns}del"}:
                            has_tracked_changes = True
                        elif element.tag == f"{word_ns}hyperlink":
                            has_hyperlinks = True
                        elif element.tag == f"{word_ns}numPr":
                            has_list_numbering = True
                        elif element.tag == f"{word_ns}customXml":
                            has_custom_xml = True
                        elif element.tag == f"{word_ns}sdt":
                            has_content_controls = True
                    if event == "end":
                        element.clear()
            if used_styles and "word/styles.xml" in names and not has_list_numbering:
                active_style: str | None = None
                with archive.open("word/styles.xml") as styles_xml:
                    for event, element in ET.iterparse(styles_xml, events=("start", "end")):
                        if event == "start":
                            if element.tag == f"{word_ns}style":
                                style_id = element.attrib.get(f"{word_ns}styleId")
                                active_style = style_id if style_id in used_styles else None
                            elif element.tag == f"{word_ns}numPr" and active_style is not None:
                                has_list_numbering = True
                        elif element.tag == f"{word_ns}style":
                            active_style = None
                        if event == "end":
                            element.clear()
            if has_tracked_changes:
                result.append({"reason": "tracked_changes_not_extracted"})
            if has_hyperlinks:
                result.append({"reason": "hyperlink_targets_not_fetched"})
            if has_list_numbering:
                result.append({"reason": "list_numbering_not_extracted"})
            if has_custom_xml:
                result.append({"reason": "custom_xml_not_extracted"})
            if has_content_controls:
                result.append({"reason": "content_controls_not_extracted"})
        stream.seek(0)
    except DocumentExtractionError:
        raise
    except (OSError, zipfile.BadZipFile, RuntimeError, ET.ParseError) as exc:
        raise DocumentExtractionError("INVALID_DOCX", "DOCX package is invalid") from exc
    return result


def _docx_blocks(stream: BinaryIO, incomplete: list[dict[str, Any]]) -> Iterator[_Block]:
    try:
        from docx import Document
    except ImportError as exc:
        raise DocumentExtractionError("PARSER_UNAVAILABLE", "Install the documents extra for DOCX") from exc
    incomplete.extend(_docx_zip_warnings(stream))
    from docx.table import Table
    from docx.text.paragraph import Paragraph

    def cell_blocks(cell: Any, table: int, row: int, column: int, depth: int) -> Iterator[_Block]:
        if depth > 8:
            incomplete.append({"reason": "nested_table_depth_limit", "table": table,
                               "row": row, "column": column})
            return
        paragraph_index = 0
        nested_index = 0
        for block in cell.iter_inner_content():
            if isinstance(block, Paragraph):
                text = block.text or ""
                for start in range(0, len(text), MAX_SEGMENT_CHARS):
                    end = min(start + MAX_SEGMENT_CHARS, len(text))
                    yield _Block(text[start:end], {
                        "kind": "docx_table_cell", "table": table, "row": row,
                        "column": column, "paragraph": paragraph_index,
                        "start": start, "end": end,
                    })
                if not text:
                    yield _Block("", {"kind": "docx_table_cell", "table": table,
                                       "row": row, "column": column,
                                       "paragraph": paragraph_index, "start": 0, "end": 0})
                paragraph_index += 1
            else:
                nested_index += 1
                yield from table_blocks(block, table * 1000 + nested_index, depth + 1)

    def table_blocks(table_object: Any, table_index: int, depth: int) -> Iterator[_Block]:
        for row_index, row in enumerate(table_object.rows):
            seen_cells: set[int] = set()
            for column_index, cell in enumerate(row.cells):
                cell_identity = id(cell._tc)
                if cell_identity in seen_cells:
                    continue
                seen_cells.add(cell_identity)
                yield from cell_blocks(cell, table_index, row_index, column_index, depth)

    try:
        stream.seek(0)
        document = Document(stream)
        paragraph_index = 0
        table_index = 0
        for block in document.iter_inner_content():
            if isinstance(block, Paragraph):
                text = block.text or ""
                for start in range(0, len(text), MAX_SEGMENT_CHARS):
                    end = min(start + MAX_SEGMENT_CHARS, len(text))
                    yield _Block(text[start:end], {
                        "kind": "docx_paragraph", "paragraph": paragraph_index,
                        "start": start, "end": end,
                    })
                if not text:
                    yield _Block("", {"kind": "docx_paragraph", "paragraph": paragraph_index,
                                       "start": 0, "end": 0})
                paragraph_index += 1
            else:
                if not isinstance(block, Table):
                    continue
                table_index += 1
                yield from table_blocks(block, table_index, 0)
    except DocumentExtractionError:
        raise
    except Exception as exc:
        raise DocumentExtractionError("DOCX_PARSE_FAILED", "DOCX could not be parsed") from exc


def _extract_document_local(
    source: Path,
    output_jsonl: Path,
    *,
    expected_sha256: str | None = None,
    expected_size_bytes: int | None = None,
    max_file_bytes: int = MAX_DOCUMENT_BYTES,
    source_fd: int | None = None,
) -> dict[str, Any]:
    """Extract to a private JSONL artifact without retaining the full document text."""
    if type(max_file_bytes) is not int or not 1 <= max_file_bytes <= MAX_DOCUMENT_BYTES:
        raise DocumentExtractionError("INVALID_FILE_LIMIT", "File limit is outside the supported range")
    suffix = source.suffix.lower()
    media_type = MEDIA_TYPES.get(suffix)
    if media_type is None:
        raise DocumentExtractionError("UNSUPPORTED_FORMAT", "Supported formats are TXT, Markdown, PDF, and DOCX")
    descriptor, initial_stat = _stable_open(source, source_fd=source_fd)
    temp_path = output_jsonl.with_name(output_jsonl.name + f".{uuid.uuid4().hex}.partial")
    try:
        if initial_stat.st_size > max_file_bytes:
            raise DocumentExtractionError("FILE_TOO_LARGE", "Document exceeds the selected file limit")
        if expected_size_bytes is not None and initial_stat.st_size != expected_size_bytes:
            raise DocumentExtractionError("SIZE_MISMATCH", "Document size does not match the upload receipt")
        source_sha = _sha256_fd(descriptor)
        if expected_sha256 is not None:
            if not SHA256_RE.fullmatch(expected_sha256) or source_sha != expected_sha256:
                raise DocumentExtractionError("HASH_MISMATCH", "Document hash does not match the upload receipt")
        os.lseek(descriptor, 0, os.SEEK_SET)
        signature = os.read(descriptor, 8)
        if suffix == ".pdf" and not signature.startswith(b"%PDF-"):
            raise DocumentExtractionError("FORMAT_MISMATCH", "File extension does not match PDF content")
        if suffix == ".docx" and not signature.startswith(b"PK\x03\x04"):
            raise DocumentExtractionError("FORMAT_MISMATCH", "File extension does not match DOCX content")
        incomplete: list[dict[str, Any]] = []
        if suffix in {".md", ".markdown"}:
            parser_name, parser_version = "utf8-markdown", "1"
            os.lseek(descriptor, 0, os.SEEK_SET)
            stream = os.fdopen(os.dup(descriptor), "rb")
            blocks = _markdown_blocks(stream)
        elif suffix == ".txt":
            parser_name, parser_version = "utf8-text", "1"
            os.lseek(descriptor, 0, os.SEEK_SET)
            stream = os.fdopen(os.dup(descriptor), "rb")
            blocks: Iterable[_Block] = _text_blocks(stream)
        elif suffix == ".pdf":
            parser_name, parser_version = "pypdf", _package_version("pypdf")
            os.lseek(descriptor, 0, os.SEEK_SET)
            stream = os.fdopen(os.dup(descriptor), "rb")
            blocks = _pdf_blocks(stream, incomplete)
        else:
            parser_name, parser_version = "python-docx", _package_version("python-docx")
            stream = os.fdopen(os.dup(descriptor), "rb")
            blocks = _docx_blocks(stream, incomplete)

        output_jsonl.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0)
        output_fd = os.open(temp_path, flags, 0o600)
        text_digest = hashlib.sha256()
        count = 0
        empty_count = 0
        extracted_size = 0
        with os.fdopen(output_fd, "w", encoding="utf-8", newline="\n") as out:
            try:
                for block in blocks:
                    text_bytes = block.text.encode("utf-8")
                    extracted_size += len(text_bytes)
                    if extracted_size > MAX_EXTRACTED_TEXT_BYTES:
                        raise DocumentExtractionError(
                            "EXTRACTION_SIZE_LIMIT", "Extracted text exceeds the configured limit"
                        )
                    text_digest.update(len(text_bytes).to_bytes(8, "big"))
                    text_digest.update(text_bytes)
                    item = {
                        "seq": count,
                        "text": block.text,
                        "content_hash": hashlib.sha256(text_bytes).hexdigest(),
                        "locator": block.locator,
                    }
                    out.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
                    count += 1
                    if not block.text.strip():
                        empty_count += 1
                out.flush()
                os.fsync(out.fileno())
            finally:
                stream.close()
        if count == 0 or (empty_count == count and not incomplete):
            incomplete.append({"reason": "no_extractable_text"})
        _verify_unchanged(descriptor, initial_stat, source_sha)
        try:
            os.link(temp_path, output_jsonl, follow_symlinks=False)
        except FileExistsError as exc:
            raise DocumentExtractionError("OUTPUT_EXISTS", "Extraction output already exists") from exc
        temp_path.unlink()
        dir_fd = os.open(output_jsonl.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        return {
            "media_type": media_type,
            "parser_name": parser_name,
            "parser_version": parser_version,
            "source_sha256": source_sha,
            "source_size_bytes": initial_stat.st_size,
            "text_sha256": text_digest.hexdigest(),
            "segment_count": count,
            "empty_segments": empty_count,
            "status": "partial" if incomplete else "complete",
            "incomplete_count": len(incomplete),
            "incomplete": incomplete[:MAX_INCOMPLETE_SAMPLES],
            "warnings": incomplete[:MAX_INCOMPLETE_SAMPLES],
        }
    except DocumentExtractionError:
        if temp_path.exists():
            temp_path.unlink()
        raise
    except OSError as exc:
        if temp_path.exists():
            temp_path.unlink()
        raise DocumentExtractionError("EXTRACTION_IO_ERROR", "Document extraction could not finish") from exc
    finally:
        stream_obj = locals().get("stream")
        if stream_obj is not None and not stream_obj.closed:
            stream_obj.close()
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass
        os.close(descriptor)


def extract_document(
    source: Path,
    output_jsonl: Path,
    *,
    expected_sha256: str | None = None,
    expected_size_bytes: int | None = None,
    max_file_bytes: int = MAX_DOCUMENT_BYTES,
) -> dict[str, Any]:
    """Run extraction in a resource-limited, no-network child process."""
    from kiber_analyst.document_sandbox import DocumentSandboxError, extract_isolated

    try:
        return extract_isolated(
            source,
            output_jsonl,
            expected_sha256=expected_sha256,
            expected_size_bytes=expected_size_bytes,
            max_file_bytes=max_file_bytes,
        )
    except DocumentSandboxError as exc:
        raise DocumentExtractionError(exc.code, str(exc)) from exc
