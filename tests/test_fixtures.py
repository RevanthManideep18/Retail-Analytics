"""The synthetic fixture must be deterministic, clearly fake, and contract-shaped."""

import csv
import io
import json
from pathlib import Path

from retail_warehouse import fixtures

ROOT = Path(__file__).resolve().parents[1]
COMMITTED = ROOT / "data" / "fixtures" / f"online_retail_synthetic_v{fixtures.FIXTURE_VERSION}.csv"


def rows():
    return list(csv.DictReader(io.StringIO(fixtures.render_csv().decode("utf-8"))))


def test_generation_is_byte_for_byte_deterministic():
    assert fixtures.render_csv() == fixtures.render_csv()


def test_committed_fixture_matches_the_generator():
    # If this fails, the generator changed: bump FIXTURE_VERSION and regenerate.
    assert COMMITTED.read_bytes() == fixtures.render_csv()


def test_committed_malformed_fixture_matches_the_generator():
    path = ROOT / "data" / "fixtures" / f"online_retail_synthetic_malformed_v{fixtures.MALFORMED_VERSION}.csv"
    assert path.read_bytes() == fixtures.render_malformed_csv()


def test_committed_deliveries_match_the_generator():
    for name in fixtures.DELIVERIES:
        path = ROOT / "data" / "fixtures" / fixtures.delivery_filename(name)
        assert path.read_bytes() == fixtures.render_delivery_csv(name)


def test_delivery_rows_are_recognisably_synthetic():
    for rows in fixtures.DELIVERIES.values():
        for _, row in rows:
            assert int(row[0].lstrip("CA")) >= 900001
            assert "SYNTHETIC" in row[2]


def test_committed_customer_changes_match_the_generator():
    for name in fixtures.CUSTOMER_CHANGES:
        path = ROOT / "data" / "fixtures" / fixtures.customer_changes_filename(name)
        assert path.read_bytes() == fixtures.render_customer_changes_csv(name)


def test_customer_change_header_matches_its_raw_contract():
    contract = json.loads((ROOT / "contracts" / "customer_changes_raw.v1.json").read_text())
    assert fixtures.CUSTOMER_CHANGES_HEADER == [c["name"] for c in contract["columns"]]


def test_malformed_rows_are_recognisably_synthetic():
    for _, row in fixtures.MALFORMED_ROWS:
        assert row[2] == "" or "SYNTHETIC" in row[2]


def test_header_matches_raw_contract_v1():
    contract = json.loads((ROOT / "contracts" / "online_retail_raw.v1.json").read_text())
    assert fixtures.HEADER == [c["name"] for c in contract["columns"]]


def test_every_value_is_recognisably_synthetic():
    for row in rows():
        assert int(row["InvoiceNo"].lstrip("CA")) >= 900001
        assert row["CustomerID"] == "" or row["CustomerID"].startswith("900")
        assert row["Description"] == "" or "SYNTHETIC" in row["Description"]


def test_scenarios_are_present():
    data = rows()
    invoices = [r["InvoiceNo"] for r in data]
    assert any(i.startswith("C") for i in invoices)  # cancellations
    assert any(i.startswith("A") for i in invoices)  # adjustments
    assert any(r["CustomerID"] == "" for r in data)  # missing customers
    assert any(r["Description"] == "" for r in data)  # missing description
    assert any(r["InvoiceDate"] == "2011-03-27 01:30:00" for r in data)  # DST gap
    repeated = [r for r in data if r["InvoiceNo"] == "900002" and r["Quantity"] == "10"]
    assert len(repeated) == 2  # genuine repeated line, not a re-ingestion
    assert len(fixtures.SCENARIOS) == 17
