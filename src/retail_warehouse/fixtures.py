"""Deterministic synthetic transactions in the UCI Online Retail layout.

EVERY ROW HERE IS INVENTED. Nothing is copied from the real dataset. Values
are chosen to be recognisably fake:

- invoice numbers 900001+ (the real data uses 536365-581587)
- customer IDs 90001+ (the real data uses 12346-18287)
- every product description contains "SYNTHETIC"

"Deterministic" means the same code always produces the same bytes: a
fixed random seed, no clock, no environment-dependent formatting. A test
checks the committed file matches a fresh generation byte for byte.

The scenario rows reproduce kinds of mess found in real transaction data,
so later milestones have something to handle. See SCENARIOS.
"""

from __future__ import annotations

import csv
import io
import random
from datetime import datetime, timedelta
from pathlib import Path

FIXTURE_VERSION = 1
SEED = 20101201
HEADER = [
    "InvoiceNo", "StockCode", "Description", "Quantity",
    "InvoiceDate", "UnitPrice", "CustomerID", "Country",
]

# (stock_code, description, unit_price as text). Prices are text on purpose:
# writing a float like 2.55 can silently become 2.5499999999999998.
CATALOG = [
    ("90001", "SYNTHETIC RED HEART LANTERN", "2.55"),
    ("90002", "SYNTHETIC WHITE TEA CUP", "1.25"),
    ("90003", "SYNTHETIC JUMBO BAG SPOTS", "1.95"),
    ("90004A", "SYNTHETIC PAPER CHAIN KIT GREEN", "2.95"),
    ("90004B", "SYNTHETIC PAPER CHAIN KIT RED", "2.95"),
    ("90005", "SYNTHETIC CAKE STAND 3 TIER", "10.95"),
    ("90006", "SYNTHETIC DOOR MAT GARDEN", "7.95"),
    ("90007", "SYNTHETIC GLASS STAR CANDLE", "0.85"),
]
CUSTOMERS = [
    ("90001", "United Kingdom"), ("90002", "United Kingdom"), ("90003", "France"),
    ("90004", "Germany"), ("90005", "United Kingdom"), ("90006", "France"),
    ("90007", "EIRE"), ("90008", "United Kingdom"), ("90009", "Netherlands"),
    ("90010", "Spain"), ("90011", "United Kingdom"), ("90012", "Australia"),
]

# Each scenario: (case id, what it exercises, rows). Rows use HEADER order.
SCENARIOS: list[tuple[str, str, list[list[str]]]] = [
    ("S01", "normal multi-line sale", [
        ["900001", "90001", "SYNTHETIC RED HEART LANTERN", "6", "2010-12-01 08:26:00", "2.55", "90001", "United Kingdom"],
        ["900001", "90005", "SYNTHETIC CAKE STAND 3 TIER", "2", "2010-12-01 08:26:00", "10.95", "90001", "United Kingdom"],
        ["900001", "90007", "SYNTHETIC GLASS STAR CANDLE", "12", "2010-12-01 08:26:00", "0.85", "90001", "United Kingdom"],
    ]),
    ("S02", "genuine repeated line: identical line twice on one invoice", [
        ["900002", "90003", "SYNTHETIC JUMBO BAG SPOTS", "10", "2010-12-01 09:02:00", "1.95", "90002", "United Kingdom"],
        ["900002", "90003", "SYNTHETIC JUMBO BAG SPOTS", "10", "2010-12-01 09:02:00", "1.95", "90002", "United Kingdom"],
    ]),
    ("S03", "invoice + stock code is not unique: same product, different quantity", [
        ["900002", "90003", "SYNTHETIC JUMBO BAG SPOTS", "4", "2010-12-01 09:02:00", "1.95", "90002", "United Kingdom"],
    ]),
    ("S04", "cancellation: 'C' invoice prefix, negative quantity", [
        ["C900003", "90005", "SYNTHETIC CAKE STAND 3 TIER", "-1", "2010-12-01 10:15:00", "10.95", "90001", "United Kingdom"],
    ]),
    ("S05", "negative quantity without 'C', no customer, zero price (stock adjustment)", [
        ["900004", "90007", "SYNTHETIC damaged", "-24", "2010-12-01 11:40:00", "0", "", "United Kingdom"],
    ]),
    ("S06", "normal sale with missing customer", [
        ["900005", "90002", "SYNTHETIC WHITE TEA CUP", "6", "2010-12-02 12:05:00", "1.25", "", "United Kingdom"],
    ]),
    ("S07", "zero price with a customer (free item?)", [
        ["900006", "90006", "SYNTHETIC DOOR MAT GARDEN", "1", "2010-12-02 13:30:00", "0.00", "90004", "Germany"],
    ]),
    ("S08", "negative unit price: 'A' invoice prefix, accounting adjustment", [
        ["A900007", "B", "SYNTHETIC Adjust bad debt", "1", "2010-12-03 14:00:00", "-1500.00", "", "United Kingdom"],
    ]),
    ("S09", "unexpectedly high price on a manual line", [
        ["900008", "M", "SYNTHETIC Manual", "1", "2010-12-03 15:20:00", "4999.99", "90005", "United Kingdom"],
    ]),
    ("S10", "non-product line: postage", [
        ["900009", "POST", "SYNTHETIC POSTAGE", "3", "2010-12-06 09:45:00", "18.00", "90006", "France"],
    ]),
    ("S11", "missing description", [
        ["900010", "90001", "", "2", "2010-12-06 10:10:00", "2.55", "90007", "EIRE"],
    ]),
    ("S12", "price with three decimals (line total needs rounding rules)", [
        ["900011", "90007", "SYNTHETIC GLASS STAR CANDLE", "3", "2010-12-07 11:11:00", "1.255", "90008", "United Kingdom"],
    ]),
    ("S13", "time that does not exist in UK local time (clocks jump 01:00 -> 02:00)", [
        ["900012", "90002", "SYNTHETIC WHITE TEA CUP", "4", "2011-03-27 01:30:00", "1.25", "90009", "Netherlands"],
    ]),
    ("S14", "time that happens twice in UK local time (clocks go back 02:00 -> 01:00)", [
        ["900013", "90002", "SYNTHETIC WHITE TEA CUP", "4", "2011-10-30 01:30:00", "1.25", "90009", "Netherlands"],
    ]),
    ("S15", "formatting noise: float-like customer id, lowercase code, extra spaces", [
        ["900014", "90004a", " SYNTHETIC PAPER CHAIN KIT GREEN ", "2", "2010-12-08 16:00:00", "2.95", "90008.0", " United Kingdom"],
    ]),
    ("S16", "extreme quantity, cancelled minutes later", [
        ["900015", "90007", "SYNTHETIC GLASS STAR CANDLE", "80000", "2010-12-09 09:00:00", "0.85", "90010", "Spain"],
        ["C900016", "90007", "SYNTHETIC GLASS STAR CANDLE", "-80000", "2010-12-09 09:05:00", "0.85", "90010", "Spain"],
    ]),
    ("S17", "month and year boundary", [
        ["900017", "90006", "SYNTHETIC DOOR MAT GARDEN", "1", "2010-12-31 23:59:00", "7.95", "90011", "United Kingdom"],
        ["900018", "90006", "SYNTHETIC DOOR MAT GARDEN", "1", "2011-01-01 00:00:00", "7.95", "90011", "United Kingdom"],
    ]),
]

FILLER_INVOICES = 60
FILLER_START = datetime(2010, 12, 1, 8, 0)
FILLER_DAYS = 61  # through 2011-01-30


def _filler_rows(rng: random.Random) -> list[list[str]]:
    """Ordinary-looking sales, so the fixture isn't only edge cases."""
    rows: list[list[str]] = []
    for n in range(FILLER_INVOICES):
        invoice = str(900100 + n)
        moment = FILLER_START + timedelta(
            days=rng.randrange(FILLER_DAYS),
            minutes=rng.randrange(10 * 60),  # 08:00 to 17:59
        )
        if rng.random() < 0.1:
            customer, country = "", "United Kingdom"
        else:
            customer, country = rng.choice(CUSTOMERS)
        for code, description, price in rng.sample(CATALOG, rng.randint(1, 4)):
            rows.append([
                invoice, code, description, str(rng.randint(1, 24)),
                moment.strftime("%Y-%m-%d %H:%M:%S"), price, customer, country,
            ])
    return rows


def generate_rows() -> list[list[str]]:
    """All rows, sorted by invoice time then invoice number (a stable sort,
    so lines inside an invoice keep their order)."""
    rows = [row for _, _, scenario_rows in SCENARIOS for row in scenario_rows]
    rows += _filler_rows(random.Random(SEED))
    return sorted(rows, key=lambda r: (r[4], r[0].lstrip("CA")))


def render_csv() -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(generate_rows())
    return buffer.getvalue().encode("utf-8")


def write_fixture(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(render_csv())
    return path


# A second, deliberately MALFORMED synthetic file. Every row breaks at least
# one staging rule (Milestone 2), so the reject path runs on a real file.
# The header is valid, so the raw layer accepts it: raw checks layout,
# staging checks values.
MALFORMED_VERSION = 1
MALFORMED_ROWS: list[tuple[str, list[str]]] = [
    ("valid control row", ["900501", "90001", "SYNTHETIC RED HEART LANTERN", "1", "2010-12-10 09:00:00", "2.55", "90001", "United Kingdom"]),
    ("invalid_quantity", ["900502", "90001", "SYNTHETIC RED HEART LANTERN", "1.5", "2010-12-10 09:01:00", "2.55", "90001", "United Kingdom"]),
    ("zero_quantity", ["900503", "90001", "SYNTHETIC RED HEART LANTERN", "0", "2010-12-10 09:02:00", "2.55", "90001", "United Kingdom"]),
    ("invalid_unit_price (currency symbol)", ["900504", "90002", "SYNTHETIC WHITE TEA CUP", "2", "2010-12-10 09:03:00", "£1.25", "90002", "United Kingdom"]),
    ("unit_price_too_precise", ["900505", "90002", "SYNTHETIC WHITE TEA CUP", "2", "2010-12-10 09:04:00", "1.2345", "90002", "United Kingdom"]),
    ("negative_price_not_adjustment", ["900506", "90002", "SYNTHETIC WHITE TEA CUP", "2", "2010-12-10 09:05:00", "-1.25", "90002", "United Kingdom"]),
    ("cancellation_with_positive_quantity", ["C900507", "90003", "SYNTHETIC JUMBO BAG SPOTS", "3", "2010-12-10 09:06:00", "1.95", "90003", "France"]),
    ("invalid_invoice_date (month 13)", ["900508", "90003", "SYNTHETIC JUMBO BAG SPOTS", "3", "2010-13-10 09:07:00", "1.95", "90003", "France"]),
    ("invalid_invoice_date (day-first format)", ["900509", "90003", "SYNTHETIC JUMBO BAG SPOTS", "3", "10/12/2010 09:08", "1.95", "90003", "France"]),
    ("invalid_invoice_no", ["INV-510", "90005", "SYNTHETIC CAKE STAND 3 TIER", "1", "2010-12-10 09:09:00", "10.95", "90004", "Germany"]),
    ("invalid_customer_id", ["900511", "90005", "SYNTHETIC CAKE STAND 3 TIER", "1", "2010-12-10 09:10:00", "10.95", "ABC12", "Germany"]),
    ("missing_country", ["900512", "90006", "SYNTHETIC DOOR MAT GARDEN", "1", "2010-12-10 09:11:00", "7.95", "90005", ""]),
    ("missing_stock_code", ["900513", "", "SYNTHETIC DOOR MAT GARDEN", "1", "2010-12-10 09:12:00", "7.95", "90005", "United Kingdom"]),
    ("wrong_field_count (9 fields)", ["900514", "90007", "SYNTHETIC GLASS STAR CANDLE", "1", "2010-12-10 09:13:00", "0.85", "90006", "France", "EXTRA"]),
    ("several reasons at once", ["C900515", "90007", "SYNTHETIC GLASS STAR CANDLE", "abc", "yesterday", "-0.85", "9006", "France"]),
]


def render_malformed_csv() -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(row for _, row in MALFORMED_ROWS)
    return buffer.getvalue().encode("utf-8")


def write_malformed_fixture(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(render_malformed_csv())
    return path


# Milestone 4: two LATER deliveries from the same source, ingested after the
# main fixture. Each row is a hand-written incremental-load scenario. After
# the main fixture the watermark is 2011-10-30 (scenario S14), so with a
# 7-day lookback the refresh window starts in October 2011.
#
# A delivery that mentions an invoice re-sends the WHOLE invoice: its lines
# replace every earlier line of that invoice (ADR 0008).
DELIVERY_VERSION = 1
DELIVERIES: dict[str, list[tuple[str, list[str]]]] = {
    "01": [
        ("on time: new two-line sale", ["900601", "90001", "SYNTHETIC RED HEART LANTERN", "6", "2011-11-01 10:00:00", "2.55", "90001", "United Kingdom"]),
        ("on time: new two-line sale", ["900601", "90005", "SYNTHETIC CAKE STAND 3 TIER", "1", "2011-11-01 10:00:00", "10.95", "90001", "United Kingdom"]),
        ("on time: new sale (corrected in delivery 02)", ["900602", "90003", "SYNTHETIC JUMBO BAG SPOTS", "5", "2011-11-02 11:30:00", "1.95", "90003", "France"]),
        ("late, inside the lookback window", ["900603", "90006", "SYNTHETIC DOOR MAT GARDEN", "2", "2011-10-28 15:00:00", "7.95", "90004", "Germany"]),
    ],
    "02": [
        ("correction outside the window: 900001 re-sent, candle 12 -> 24, cake stand line removed",
         ["900001", "90001", "SYNTHETIC RED HEART LANTERN", "6", "2010-12-01 08:26:00", "2.55", "90001", "United Kingdom"]),
        ("correction outside the window (second line)",
         ["900001", "90007", "SYNTHETIC GLASS STAR CANDLE", "24", "2010-12-01 08:26:00", "0.85", "90001", "United Kingdom"]),
        ("correction inside the window: 900602 quantity 5 -> 15",
         ["900602", "90003", "SYNTHETIC JUMBO BAG SPOTS", "15", "2011-11-02 11:30:00", "1.95", "90003", "France"]),
        ("on time: new sale", ["900604", "90002", "SYNTHETIC WHITE TEA CUP", "12", "2011-11-05 09:00:00", "1.25", "90005", "United Kingdom"]),
        ("late, outside the lookback window", ["900605", "90004B", "SYNTHETIC PAPER CHAIN KIT RED", "3", "2011-01-15 14:00:00", "2.95", "90006", "France"]),
    ],
}


def delivery_filename(name: str) -> str:
    return f"online_retail_synthetic_delivery_{name}_v{DELIVERY_VERSION}.csv"


def render_delivery_csv(name: str) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(row for _, row in DELIVERIES[name])
    return buffer.getvalue().encode("utf-8")


def write_delivery(name: str, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(render_delivery_csv(name))
    return path


# Milestone 7: a SYNTHETIC customer change feed, a second source. Each row
# says "from this instant on, this customer's tracked attributes are ...".
# Times are UTC instants with an explicit 'Z', so history intervals never
# hit daylight-saving gaps or overlaps. Every scenario is pinned to real
# fixture sales (see the case text).
CUSTOMER_CHANGES_VERSION = 1
CUSTOMER_CHANGES_HEADER = ["CustomerID", "EffectiveAtUTC", "Country", "Segment"]
_INITIAL = "2010-11-01T00:00:00Z"
CUSTOMER_CHANGES: dict[str, list[tuple[str, list[str]]]] = {
    "01": [
        ("initial", ["90001", _INITIAL, "United Kingdom", "retail"]),
        ("initial", ["90002", _INITIAL, "United Kingdom", "retail"]),
        ("initial", ["90003", _INITIAL, "France", "retail"]),
        ("initial", ["90004", _INITIAL, "Germany", "wholesale"]),
        ("initial", ["90005", _INITIAL, "United Kingdom", "retail"]),
        ("exact duplicate row: must not create a second version", ["90005", _INITIAL, "United Kingdom", "retail"]),
        ("initial", ["90006", _INITIAL, "France", "retail"]),
        ("initial", ["90007", _INITIAL, "EIRE", "retail"]),
        ("initial", ["90008", _INITIAL, "United Kingdom", "retail"]),
        ("initial", ["90009", _INITIAL, "Netherlands", "retail"]),
        ("initial", ["90010", _INITIAL, "Spain", "wholesale"]),
        ("first record AFTER early sales (Dec 9-31): the first version must cover them",
         ["90011", "2011-01-01T00:00:00Z", "United Kingdom", "retail"]),
        # 90012 is deliberately absent: it buys, but the feed never mentions it.
        ("moves to France between sales on Dec 10 and Dec 22", ["90001", "2010-12-20T12:00:00Z", "France", "retail"]),
        ("becomes wholesale between sales on Dec 1 and Dec 5", ["90002", "2010-12-03T00:00:00Z", "United Kingdom", "wholesale"]),
        ("no-op change (same values): must not create a version", ["90003", "2010-12-15T00:00:00Z", "France", "retail"]),
        ("moves to Belgium between sales on Jan 3 and Jan 15", ["90006", "2011-01-10T00:00:00Z", "Belgium", "retail"]),
        ("becomes wholesale (corrected in file 02)", ["90007", "2010-12-15T00:00:00Z", "EIRE", "wholesale"]),
    ],
    "02": [
        ("arrives late but is EARLIER than file 01's Jan 10 change", ["90006", "2010-12-24T00:00:00Z", "Netherlands", "retail"]),
        ("correction of file 01's event at the same instant: still retail", ["90007", "2010-12-15T00:00:00Z", "EIRE", "retail"]),
        ("re-sent identical event", ["90001", "2010-12-20T12:00:00Z", "France", "retail"]),
        ("invalid customer id", ["ABC12", "2011-01-05T10:00:00Z", "France", "retail"]),
        ("naive timestamp (no Z): rejected, the instant is ambiguous", ["90008", "2011-01-05 10:00:00", "United Kingdom", "wholesale"]),
    ],
}


def customer_changes_filename(name: str) -> str:
    return f"customer_changes_synthetic_{name}_v{CUSTOMER_CHANGES_VERSION}.csv"


def render_customer_changes_csv(name: str) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(CUSTOMER_CHANGES_HEADER)
    writer.writerows(row for _, row in CUSTOMER_CHANGES[name])
    return buffer.getvalue().encode("utf-8")


def write_customer_changes(name: str, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(render_customer_changes_csv(name))
    return path
