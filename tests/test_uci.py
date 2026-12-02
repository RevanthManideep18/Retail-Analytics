"""Milestone 10: optional real data. No network: a tiny workbook is built here."""

import csv
import json
import zipfile

import pytest

from retail_warehouse.report import source_banner
from retail_warehouse.uci import convert, excel_date_text, number_text

NS = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
STRINGS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID",
           "Country", "85123A", "WHITE HANGING HEART T-LIGHT HOLDER", "United Kingdom", "C536379", "D", "Discount"]


def _cell(ref, value, kind=None):
    t = f' t="{kind}"' if kind else ""
    return f'<c r="{ref}"{t}><v>{value}</v></c>'


def _xlsx(path, rows):
    sst = "".join(f"<si><t>{s}</t></si>" for s in STRINGS)
    body = "".join(f'<row r="{i}">{"".join(cells)}</row>' for i, cells in enumerate(rows, start=1))
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("xl/workbook.xml", f"<workbook {NS}/>")
        z.writestr("xl/sharedStrings.xml", f"<sst {NS}>{sst}</sst>")
        z.writestr("xl/worksheets/sheet1.xml", f"<worksheet {NS}><sheetData>{body}</sheetData></worksheet>")


def s(ref, text):
    return _cell(ref, STRINGS.index(text), "s")


HEADER_ROW = [s(f"{c}1", h) for c, h in zip("ABCDEFGH", STRINGS[:8])]


def test_spreadsheet_numbers_become_the_text_a_person_typed():
    assert number_text("2.5499999999999998") == "2.55"  # binary float noise removed, no rounding invented
    assert number_text("17850") == "17850" and number_text("17850.0") == "17850"
    assert number_text("0.001") == "0.001"
    assert excel_date_text("40513.351388888892") == "2010-12-01 08:26:00"  # Excel serial day + fraction


def test_workbook_is_converted_to_the_raw_contract_layout(tmp_path):
    book = tmp_path / "Online Retail.xlsx"
    _xlsx(book, [
        HEADER_ROW,
        [_cell("A2", "536365"), s("B2", "85123A"), s("C2", "WHITE HANGING HEART T-LIGHT HOLDER"), _cell("D2", "6"),
         _cell("E2", "40513.351388888892"), _cell("F2", "2.5499999999999998"), _cell("G2", "17850"),
         s("H2", "United Kingdom")],
        # A discount on a C invoice with no customer: column G missing entirely.
        [s("A3", "C536379"), s("B3", "D"), s("C3", "Discount"), _cell("D3", "-1"),
         _cell("E3", "40513.395833333336"), _cell("F3", "27.5"), s("H3", "United Kingdom")],
        [_cell("A4", "536366")],  # beyond the limit
    ])
    out = tmp_path / "inbox" / "uci.csv"
    assert convert(book, out, limit=2) == 2
    rows = list(csv.reader(out.open(encoding="utf-8")))
    assert rows[1] == ["536365", "85123A", "WHITE HANGING HEART T-LIGHT HOLDER", "6", "2010-12-01 08:26:00",
                       "2.55", "17850", "United Kingdom"]
    assert rows[2] == ["C536379", "D", "Discount", "-1", "2010-12-01 09:30:00", "27.5", "", "United Kingdom"]
    assert not list(out.parent.glob("*.tmp"))  # written to a temp name, then renamed


def test_an_unexpected_header_is_refused(tmp_path):
    book = tmp_path / "Online Retail.xlsx"
    _xlsx(book, [[s("A1", "StockCode")]])
    with pytest.raises(ValueError, match="unexpected header"):
        convert(book, tmp_path / "out.csv", limit=10)


def _manifest(tmp_path, *sources):
    lines = [json.dumps({"status": "accepted", "contract": "online_retail_raw", "source_name": name,
                         "source_synthetic": synthetic, "source_license": "CC BY 4.0",
                         "source_attribution": f"{name} attribution."}) for name, synthetic in sources]
    (tmp_path / "manifest.jsonl").write_text("\n".join(lines) + "\n")
    return tmp_path


def test_report_banner_follows_the_manifest(tmp_path):
    assert "Synthetic data" in source_banner(_manifest(tmp_path, ("online_retail_synthetic", True)))
    real = source_banner(_manifest(tmp_path, ("uci_online_retail", False)))
    assert "uci_online_retail attribution." in real and "Synthetic" not in real
    mixed = source_banner(_manifest(tmp_path, ("online_retail_synthetic", True), ("uci_online_retail", False)))
    assert mixed.startswith("> **WARNING: synthetic and real rows are mixed")
