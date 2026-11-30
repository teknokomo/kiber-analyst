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
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator

MAX_DOCUMENT_BYTES = 4_000_000_000
MAX_SEGMENT_CHARS = 4_000
MAX_READ_BYTES = 64 * 1024
MAX_DOCX_ENTRIES = 10_000
MAX_DOCX_EXPANDED_BYTES = 512 * 1024 * 1024
MAX_DOCX_MEMBER_BYTES = 256 * 1024 * 1024
MAX_DOCX_COMPRESSION_RATIO = 200
MAX_EXTRACTED_TEXT_BYTES = 512 * 1024 * 1024
MAX_INCOMPLETE_SAMPLES = 100
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")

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


def _stable_open(path: Path) -> tuple[int, os.stat_result]:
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
            if any(name.startswith("word/media/") for name in names):
                result.append({"reason": "embedded_media_not_extracted"})
            with archive.open("word/document.xml") as document_xml:
                tail = b""
                has_tracked_changes = False
                while True:
                    chunk = document_xml.read(MAX_READ_BYTES)
                    if not chunk:
                        break
                    window = tail + chunk
                    if re.search(rb"<(?:[A-Za-z0-9_]+:)?(?:ins|del)\b", window):
                        has_tracked_changes = True
                        break
                    tail = window[-32:]
            if has_tracked_changes:
                result.append({"reason": "tracked_changes_not_extracted"})
        stream.seek(0)
    except DocumentExtractionError:
        raise
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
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


def extract_document(
    source: Path,
    output_jsonl: Path,
    *,
    expected_sha256: str | None = None,
    expected_size_bytes: int | None = None,
    max_file_bytes: int = MAX_DOCUMENT_BYTES,
) -> dict[str, Any]:
    """Extract to a private JSONL artifact without retaining the full document text."""
    if type(max_file_bytes) is not int or not 1 <= max_file_bytes <= MAX_DOCUMENT_BYTES:
        raise DocumentExtractionError("INVALID_FILE_LIMIT", "File limit is outside the supported range")
    suffix = source.suffix.lower()
    media_type = MEDIA_TYPES.get(suffix)
    if media_type is None:
        raise DocumentExtractionError("UNSUPPORTED_FORMAT", "Supported formats are TXT, Markdown, PDF, and DOCX")
    descriptor, initial_stat = _stable_open(source)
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
        if suffix in {".txt", ".md", ".markdown"}:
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
