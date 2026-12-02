"""Optional real data: UCI Online Retail (Chen, 2015, CC BY 4.0).

    python -m retail_warehouse fetch-uci [--rows 50000] [--zip path/to/online+retail.zip]

Downloads the dataset's zip (or uses a local copy), reads ``Online Retail.xlsx``
with the standard library only (an .xlsx file is a zip of XML documents),
and writes the first N rows as a CSV in the layout ``online_retail_raw`` v1
expects, into the inbox of a SEPARATE data folder (default ``data/uci/``),
so real and synthetic rows never mix. Then:

    python -m retail_warehouse --raw-root data/uci/raw --staging-root data/uci/staging \\
        --current-root data/uci/current --warehouse-path data/uci/warehouse/retail.duckdb \\
        --runs-root data/uci/runs run --inbox data/uci/inbox --report-out reports/uci_report.md

The conversion is the only place that touches spreadsheet types, and it
undoes them carefully:

- **dates** are Excel serial numbers (days since 1899-12-30, time as a
  fraction): converted and rounded to the second (the data has minutes);
- **prices** are binary floats (2.55 is stored as 2.5499999999999998): the
  shortest text that round-trips the float is written (``repr``), which is
  what the person typed; never ``f"{x:.2f}"``, which would invent rounding;
- **whole numbers** (quantity, customer ID) written without ``.0``;
- text cells come from the shared-strings table, unchanged.

Nothing is cleaned beyond that: staging's contract decides what's valid.
"""

from __future__ import annotations

import csv
import io
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

from retail_warehouse import fixtures

UCI_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
XLSX_NAME = "Online Retail.xlsx"
NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
EXCEL_EPOCH = datetime(1899, 12, 30)
MAX_ZIP_BYTES = 100_000_000  # the real file is ~23 MB; refuse anything absurd


def download(dest: Path, url: str = UCI_URL) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(url, headers={"User-Agent": "retail-analytics-warehouse (learning project)"})
    with urllib.request.urlopen(request, timeout=120) as response, dest.open("wb") as out:
        total = 0
        while chunk := response.read(1 << 20):
            total += len(chunk)
            if total > MAX_ZIP_BYTES:
                raise ValueError(f"download larger than {MAX_ZIP_BYTES} bytes; refusing")
            out.write(chunk)
    return dest


def _xlsx_bytes(zip_path: Path) -> bytes:
    """The workbook inside the dataset zip (the zip may hold the xlsx directly)."""
    with zipfile.ZipFile(zip_path) as outer:
        names = outer.namelist()
        if "xl/workbook.xml" in names:  # already an xlsx
            return zip_path.read_bytes()
        match = next((n for n in names if n.endswith(XLSX_NAME)), None)
        if match is None:
            raise ValueError(f"{XLSX_NAME} not found in {zip_path} (contains {names})")
        if outer.getinfo(match).file_size > MAX_ZIP_BYTES:
            raise ValueError(f"{match} is unexpectedly large; refusing")
        return outer.read(match)


def _shared_strings(book: zipfile.ZipFile) -> list[str]:
    if "xl/sharedStrings.xml" not in book.namelist():
        return []
    strings = []
    for _, elem in ET.iterparse(book.open("xl/sharedStrings.xml")):
        if elem.tag == f"{NS}si":
            strings.append("".join(t.text or "" for t in elem.iter(f"{NS}t")))
            elem.clear()
    return strings


def _column(ref: str) -> int:
    """'C12' -> 2 (zero-based column index)."""
    n = 0
    for ch in ref:
        if not ch.isalpha():
            break
        n = n * 26 + ord(ch.upper()) - 64
    return n - 1


def number_text(raw: str) -> str:
    """A spreadsheet number as the text a person would have typed."""
    value = float(raw)
    if value.is_integer():
        return str(int(value))
    return repr(value)  # shortest round-trip text: 2.5499999999999998 -> '2.55'


def excel_date_text(raw: str) -> str:
    moment = EXCEL_EPOCH + timedelta(days=float(raw))
    moment = (moment + timedelta(microseconds=500_000)).replace(microsecond=0)  # nearest second
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def read_rows(xlsx: bytes, limit: int | None = None):
    """Yield each data row as a list of 8 strings in HEADER order."""
    with zipfile.ZipFile(io.BytesIO(xlsx)) as book:
        strings = _shared_strings(book)
        sheet = next(n for n in sorted(book.namelist()) if n.startswith("xl/worksheets/sheet"))
        header: list[str] | None = None
        emitted = 0
        for _, elem in ET.iterparse(book.open(sheet)):
            if elem.tag != f"{NS}row":
                continue
            cells: dict[int, tuple[str | None, str]] = {}
            for c in elem.iter(f"{NS}c"):
                v = c.find(f"{NS}v")
                inline = c.find(f"{NS}is")
                if c.get("t") == "s" and v is not None:
                    cells[_column(c.get("r", "A"))] = ("s", strings[int(v.text or 0)])
                elif c.get("t") == "inlineStr" and inline is not None:
                    cells[_column(c.get("r", "A"))] = ("s", "".join(t.text or "" for t in inline.iter(f"{NS}t")))
                elif v is not None:
                    cells[_column(c.get("r", "A"))] = (c.get("t"), v.text or "")
            elem.clear()
            values = [cells.get(i, (None, ""))for i in range(max(cells) + 1)] if cells else []
            if header is None:
                header = [text for _, text in values]
                if header[: len(fixtures.HEADER)] != fixtures.HEADER:
                    raise ValueError(f"unexpected header {header}; expected {fixtures.HEADER}")
                continue
            row = []
            for i, name in enumerate(fixtures.HEADER):
                kind, text = values[i] if i < len(values) else (None, "")
                if kind == "s" or kind == "str" or text == "":
                    row.append(text)
                elif name == "InvoiceDate":
                    row.append(excel_date_text(text))
                else:
                    row.append(number_text(text))
            yield row
            emitted += 1
            if limit is not None and emitted >= limit:
                return


def convert(zip_path: Path, out_csv: Path, limit: int) -> int:
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_csv.with_suffix(".csv.tmp")
    count = 0
    with tmp.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(fixtures.HEADER)
        for row in read_rows(_xlsx_bytes(zip_path), limit):
            writer.writerow(row)
            count += 1
    tmp.replace(out_csv)  # never leave a half-written file in an inbox
    return count
