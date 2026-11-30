"""Raw landing: exact preservation, manifest, repeated ingestion, schema versions."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.ingest import IngestionError, Manifest, ingest_file, verify_raw

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
SOURCE = "online_retail_synthetic"


class Clock:
    """Deterministic, strictly increasing UTC clock."""

    def __init__(self):
        self.t = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

    def __call__(self):
        self.t += timedelta(seconds=1)
        return self.t


@pytest.fixture
def env(tmp_path):
    fixture = fixtures.write_fixture(tmp_path / "incoming" / "online_retail_synthetic_v1.csv")
    return tmp_path / "raw", fixture, Clock()


def ingest(raw, path, clock, source=SOURCE):
    return ingest_file(path, source, raw, CONTRACTS, now=clock)


def test_accepted_file_is_preserved_exactly_with_metadata(env):
    raw, fixture, clock = env
    record = ingest(raw, fixture, clock)

    stored = raw / record["stored_path"]
    assert stored.read_bytes() == fixture.read_bytes()
    assert record["sha256"] == hashlib.sha256(fixture.read_bytes()).hexdigest()
    assert stored.parent.name == f"sha256-{record['sha256']}"
    assert not stored.stat().st_mode & 0o222  # read-only
    assert record["status"] == "accepted"
    assert (record["contract"], record["schema_version"]) == ("online_retail_raw", 1)
    assert record["row_count"] == len(fixtures.generate_rows()) == 176
    assert record["source_synthetic"] is True
    assert "CC BY 4.0" in record["source_attribution"]
    assert record["ingested_at_utc"] == "2026-11-30T12:00:01+00:00"
    assert json.loads((stored.parent / "metadata.json").read_text()) == record
    assert Manifest(raw / "manifest.jsonl").records() == [record]


def test_repeated_ingestion_is_recorded_but_not_copied(env):
    raw, fixture, clock = env
    first = ingest(raw, fixture, clock)
    second = ingest(raw, fixture, clock)

    assert second["status"] == "duplicate_ingestion"
    assert second["duplicate_of"] == first["ingestion_id"]
    assert second["stored_path"] == first["stored_path"]
    assert len(list(raw.rglob("*.csv"))) == 1
    assert [r["status"] for r in Manifest(raw / "manifest.jsonl").records()] == [
        "accepted", "duplicate_ingestion"
    ]


def test_same_bytes_under_a_new_filename_is_still_a_repeat(env):
    raw, fixture, clock = env
    first = ingest(raw, fixture, clock)
    renamed = fixture.with_name("resent_copy.csv")
    renamed.write_bytes(fixture.read_bytes())
    assert ingest(raw, renamed, clock)["duplicate_of"] == first["ingestion_id"]


def test_one_changed_byte_is_a_new_file(env):
    raw, fixture, clock = env
    first = ingest(raw, fixture, clock)
    changed = fixture.with_name("corrected.csv")
    changed.write_bytes(fixture.read_bytes().replace(b",6,2010-12-01 08:26:00", b",7,2010-12-01 08:26:00", 1))

    second = ingest(raw, changed, clock)
    assert second["status"] == "accepted"
    assert second["sha256"] != first["sha256"]
    assert len(list(raw.rglob("*.csv"))) == 2


def test_genuine_repeated_rows_inside_a_file_are_kept(env):
    raw, fixture, clock = env
    stored = raw / ingest(raw, fixture, clock)["stored_path"]
    line = b"900002,90003,SYNTHETIC JUMBO BAG SPOTS,10,2010-12-01 09:02:00,1.95,90002,United Kingdom\n"
    assert stored.read_bytes().count(line) == 2  # raw never deduplicates rows


@pytest.mark.parametrize(
    "header, expected_diff",
    [
        (b"InvoiceNo,StockCode,Description,Quantity,InvoiceDate,Price,CustomerID,Country",
         {"missing_columns": ["UnitPrice"], "unexpected_columns": ["Price"]}),
        (b"StockCode,InvoiceNo,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country",
         {"order_changed": ["true"]}),
        (b"InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID",
         {"missing_columns": ["Country"]}),
    ],
    ids=["renamed-column", "reordered", "dropped-column"],
)
def test_unknown_schema_is_preserved_but_rejected(env, header, expected_diff):
    raw, fixture, clock = env
    body = fixture.read_bytes().split(b"\n", 1)[1]
    odd = fixture.with_name("odd_schema.csv")
    odd.write_bytes(header + b"\n" + body)

    record = ingest(raw, odd, clock)
    assert record["status"] == "rejected_schema"
    assert record["schema_version"] is None
    for key, value in expected_diff.items():
        assert record["schema_diff"][key] == value
    assert (raw / record["stored_path"]).read_bytes() == odd.read_bytes()


def test_byte_order_mark_is_tolerated(env):
    raw, fixture, clock = env
    bom = fixture.with_name("with_bom.csv")
    bom.write_bytes(b"\xef\xbb\xbf" + fixture.read_bytes())
    record = ingest(raw, bom, clock)
    assert record["status"] == "accepted"
    assert record["header"][0] == "InvoiceNo"


def test_quoted_newline_is_one_row_not_two(env):
    raw, fixture, clock = env
    path = fixture.with_name("quoted.csv")
    path.write_bytes(
        b"InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country\n"
        b'900001,90001,"SYNTHETIC TWO\nLINES",1,2010-12-01 08:00:00,1.00,90001,United Kingdom\n'
    )
    assert ingest(raw, path, clock)["row_count"] == 1


def test_unreadable_bytes_are_preserved_but_rejected(env):
    raw, fixture, clock = env
    path = fixture.with_name("latin1.csv")
    path.write_bytes(fixture.read_bytes().replace(b"SYNTHETIC DOOR", b"SYNTH\xe9TIC DOOR", 1))
    record = ingest(raw, path, clock)
    assert record["status"] == "rejected_unreadable"
    assert "UnicodeDecodeError" in record["schema_diff"]["error"][0]
    assert (raw / record["stored_path"]).exists()


def test_missing_file_and_unknown_source_record_nothing(env):
    raw, fixture, clock = env
    with pytest.raises(IngestionError, match="not found"):
        ingest(raw, fixture.with_name("nope.csv"), clock)
    with pytest.raises(IngestionError, match="unknown source"):
        ingest(raw, fixture, clock, source="mystery")
    assert not (raw / "manifest.jsonl").exists()


def test_manifest_is_append_only(env):
    raw, fixture, clock = env
    ingest(raw, fixture, clock)
    before = (raw / "manifest.jsonl").read_bytes()
    ingest(raw, fixture, clock)
    after = (raw / "manifest.jsonl").read_bytes()
    assert after.startswith(before) and len(after) > len(before)


def test_raw_folders_are_not_mistaken_for_hive_partitions(env):
    import duckdb

    raw, fixture, clock = env
    stored = raw / ingest(raw, fixture, clock)["stored_path"]
    columns = duckdb.sql(f"DESCRIBE SELECT * FROM read_csv('{stored}')").fetchall()
    assert [c[0] for c in columns] == fixtures.HEADER  # no surprise extra column


def test_verify_raw_detects_tampering_and_missing_files(env):
    raw, fixture, clock = env
    stored = raw / ingest(raw, fixture, clock)["stored_path"]
    assert verify_raw(raw) == []

    stored.chmod(0o644)
    stored.write_bytes(stored.read_bytes() + b"tampered\n")
    assert "hash mismatch" in verify_raw(raw)[0][1]

    stored.unlink()
    assert verify_raw(raw)[0][1] == "missing"


def test_cli_exit_codes(env, capsys):
    raw, fixture, _ = env
    args = ["--raw-root", str(raw), "ingest", "--source-name", SOURCE]
    assert main(args + [str(fixture)]) == 0
    assert main(args + [str(fixture)]) == 0  # duplicate is a safe no-op
    odd = fixture.with_name("odd.csv")
    odd.write_bytes(b"a,b\n1,2\n")
    assert main(args + [str(odd)]) == 2  # rejected: needs attention
    assert main(args + [str(fixture.with_name("missing.csv"))]) == 1
