from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path

import pytest

from kiber_analyst.document_extract import (
    DocumentExtractionError,
    extract_document,
)


def _rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_utf8_text_streams_exact_unicode_chunks_and_stable_locators(tmp_path: Path) -> None:
    source = tmp_path / "notes.txt"
    content = "\ufeffПривет, мир!\r\n" + ("я" * 4_010) + "\nконец"
    source.write_text(content, encoding="utf-8")
    output = tmp_path / "out" / "segments.jsonl"

    report = extract_document(source, output)

    rows = _rows(output)
    assert report["status"] == "complete"
    assert report["parser_name"] == "utf8-text"
    assert report["source_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert report["segment_count"] == len(rows) == 2
    assert "".join(row["text"] for row in rows) == content.lstrip("\ufeff")
    assert all(len(row["text"]) <= 4_000 for row in rows)
    assert all(
        row["content_hash"] == hashlib.sha256(row["text"].encode()).hexdigest()
        for row in rows
    )
    assert rows[0]["locator"] == {
        "kind": "text", "start": 0, "end": 4_000, "line_start": 1, "line_end": 2,
    }
    assert rows[-1]["locator"]["line_start"] == 2
    assert not list(output.parent.glob("*.partial"))


def test_empty_text_is_reported_as_partial_and_keeps_original(tmp_path: Path) -> None:
    source = tmp_path / "empty.md"
    source.write_bytes(b"")
    output = tmp_path / "segments.jsonl"

    report = extract_document(source, output)

    assert report["status"] == "partial"
    assert report["segment_count"] == 0
    assert report["incomplete"] == [{"reason": "no_extractable_text"}]
    assert source.read_bytes() == b""
    assert output.read_bytes() == b""


def test_rejects_wrong_hash_size_limit_symlink_and_format(tmp_path: Path) -> None:
    source = tmp_path / "file.txt"
    source.write_text("тест", encoding="utf-8")
    output = tmp_path / "segments.jsonl"

    with pytest.raises(DocumentExtractionError) as wrong_hash:
        extract_document(source, output, expected_sha256="0" * 64)
    assert wrong_hash.value.code == "HASH_MISMATCH"

    with pytest.raises(DocumentExtractionError) as wrong_size:
        extract_document(source, output, expected_size_bytes=999)
    assert wrong_size.value.code == "SIZE_MISMATCH"

    with pytest.raises(DocumentExtractionError) as too_large:
        extract_document(source, output, max_file_bytes=1)
    assert too_large.value.code == "FILE_TOO_LARGE"

    pdf_named_text = tmp_path / "wrong.pdf"
    pdf_named_text.write_text("not a PDF", encoding="utf-8")
    with pytest.raises(DocumentExtractionError) as mismatch:
        extract_document(pdf_named_text, output)
    assert mismatch.value.code == "FORMAT_MISMATCH"

    link = tmp_path / "linked.txt"
    link.symlink_to(source)
    with pytest.raises(DocumentExtractionError) as unsafe:
        extract_document(link, output)
    assert unsafe.value.code == "UNSAFE_FILE"
    assert not output.exists()


def test_changed_source_during_extraction_is_not_published(tmp_path: Path, monkeypatch) -> None:
    source = tmp_path / "mutable.txt"
    source.write_text("до", encoding="utf-8")
    output = tmp_path / "segments.jsonl"
    import kiber_analyst.document_extract as extraction

    original = extraction._text_blocks

    def change_after_read(stream):
        iterator = original(stream)
        yield next(iterator)
        source.write_text("после изменения", encoding="utf-8")
        yield from iterator

    monkeypatch.setattr(extraction, "_text_blocks", change_after_read)
    with pytest.raises(DocumentExtractionError) as changed:
        extract_document(source, output)
    assert changed.value.code == "SOURCE_CHANGED"
    assert not output.exists()
    assert not list(tmp_path.glob("*.partial"))


def test_pdf_blank_page_is_explicitly_partial(tmp_path: Path) -> None:
    pypdf = pytest.importorskip("pypdf")
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=612, height=792)
    source = tmp_path / "scan.pdf"
    with source.open("wb") as stream:
        writer.write(stream)
    output = tmp_path / "segments.jsonl"

    report = extract_document(source, output)

    assert report["parser_name"] == "pypdf"
    assert report["status"] == "partial"
    assert report["incomplete"] == [{"reason": "no_text_layer", "page": 1}]
    row = _rows(output)[0]
    assert row["text"] == ""
    assert row["locator"] == {
        "kind": "pdf_page", "page": 1, "start": 0, "end": 0,
        "extraction": "text_layer",
    }


def test_encrypted_pdf_is_rejected_without_modifying_it(tmp_path: Path) -> None:
    pypdf = pytest.importorskip("pypdf")
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=612, height=792)
    writer.encrypt("synthetic-password")
    source = tmp_path / "locked.pdf"
    with source.open("wb") as stream:
        writer.write(stream)
    original = source.read_bytes()

    with pytest.raises(DocumentExtractionError) as encrypted:
        extract_document(source, tmp_path / "segments.jsonl")
    assert encrypted.value.code == "ENCRYPTED_PDF"
    assert source.read_bytes() == original


def test_docx_preserves_paragraph_table_order_and_nested_table_locators(tmp_path: Path) -> None:
    docx = pytest.importorskip("docx")
    document = docx.Document()
    document.add_paragraph("до таблицы")
    table = document.add_table(rows=1, cols=2)
    table.cell(0, 0).text = "ячейка А"
    table.cell(0, 1).text = "ячейка Б"
    nested = table.cell(0, 0).add_table(rows=1, cols=1)
    nested.cell(0, 0).text = "вложенная"
    document.add_paragraph("после таблицы")
    source = tmp_path / "ordered.docx"
    document.save(source)
    output = tmp_path / "segments.jsonl"

    report = extract_document(source, output)

    rows = _rows(output)
    texts = [row["text"] for row in rows]
    assert report["parser_name"] == "python-docx"
    assert report["status"] == "complete"
    assert texts == ["до таблицы", "ячейка А", "вложенная", "", "ячейка Б", "после таблицы"]
    assert [row["locator"]["kind"] for row in rows] == [
        "docx_paragraph", "docx_table_cell", "docx_table_cell", "docx_table_cell",
        "docx_table_cell", "docx_paragraph",
    ]
    assert all(row["content_hash"] == hashlib.sha256(row["text"].encode()).hexdigest()
               for row in rows)


def test_docx_expansion_limit_is_checked_before_document_parser(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("docx")
    import kiber_analyst.document_extract as extraction

    source = tmp_path / "bomb.docx"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr("[Content_Types].xml", "ok")
        archive.writestr("word/document.xml", "x" * 4096)
    monkeypatch.setattr(extraction, "MAX_DOCX_MEMBER_BYTES", 1024)

    with pytest.raises(DocumentExtractionError) as limited:
        extraction.extract_document(source, tmp_path / "segments.jsonl")
    assert limited.value.code == "DOCX_EXPANSION_LIMIT"


def test_successful_extraction_is_create_only(tmp_path: Path) -> None:
    source = tmp_path / "same.txt"
    source.write_text("one", encoding="utf-8")
    output = tmp_path / "segments.jsonl"
    output.write_text("preserve", encoding="utf-8")

    with pytest.raises(DocumentExtractionError) as exists:
        extract_document(source, output)
    assert exists.value.code == "OUTPUT_EXISTS"
    assert output.read_text(encoding="utf-8") == "preserve"
