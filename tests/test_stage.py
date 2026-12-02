"""Staging: typed parsing, reject reasons, quality flags, row identity, time zones."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.ingest import ingest_file
from retail_warehouse.stage import (
    StagingContract,
    StagingError,
    resolve_local_time,
    stage_file,
    stage_ingestion,
    validate_record,
    write_preview,
)

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
CONTRACT = StagingContract.load(CONTRACTS / "sales_line_staging.v1.json")
LONDON = ZoneInfo("Europe/London")
SHA = "ab" * 32


def stage_bytes(tmp_path, data: bytes, name="f.csv", sha=SHA):
    path = tmp_path / name
    path.write_bytes(data)
    return stage_file(path, "ing_test", sha, CONTRACT)


@pytest.fixture(scope="module")
def fixture_result(tmp_path_factory):
    return stage_bytes(tmp_path_factory.mktemp("v1"), fixtures.render_csv())


def lines(result, invoice):
    return [line for line in result.accepted if line.invoice_no == invoice]


def only(result, invoice):
    [line] = lines(result, invoice)
    return line


# --- the clean-but-messy fixture: everything accepted, with the right flags ---

def test_fixture_v1_is_fully_accepted(fixture_result):
    assert (fixture_result.input_count, len(fixture_result.rejected)) == (176, 0)


def test_identical_lines_get_distinct_ids_and_occurrence_keys(fixture_result):
    rows = lines(fixture_result, "900002")
    assert [r.quantity for r in rows] == [10, 10, 4]
    assert len({r.source_row_id for r in rows}) == 3
    assert [r.line_key for r in rows] == ["900002|90003|1", "900002|90003|2", "900002|90003|3"]
    assert rows[0].source_row_id == f"{SHA[:16]}-{rows[0].source_record_number:07d}"


def test_invoice_types(fixture_result):
    assert only(fixture_result, "C900003").invoice_type == "cancellation"
    assert only(fixture_result, "C900003").quantity == -1
    assert only(fixture_result, "A900007").invoice_type == "adjustment"
    assert only(fixture_result, "900005").invoice_type == "sale"


def test_stock_adjustment_line_is_flagged_not_rejected(fixture_result):
    line = only(fixture_result, "900004")
    assert line.customer_id is None
    assert {"negative_quantity_without_cancellation", "zero_price", "missing_customer"} <= set(line.flags)


def test_negative_price_is_valid_only_on_adjustments(fixture_result):
    line = only(fixture_result, "A900007")
    assert line.unit_price == Decimal("-1500.00")
    assert {"price_outlier", "non_product_line", "missing_customer"} <= set(line.flags)


def test_unexpected_and_non_product_prices(fixture_result):
    assert {"price_outlier", "non_product_line"} <= set(only(fixture_result, "900008").flags)
    post = only(fixture_result, "900009")
    assert (post.product_category, post.line_amount) == ("non_product", Decimal("54.00"))


def test_money_is_exact_decimal(fixture_result):
    line = only(fixture_result, "900011")
    assert isinstance(line.unit_price, Decimal) and isinstance(line.line_amount, Decimal)
    assert line.line_amount == Decimal("3.765")  # a float would give 3.7649999999999997


def test_missing_description_becomes_none(fixture_result):
    line = only(fixture_result, "900010")
    assert line.description is None and "missing_description" in line.flags


def test_formatting_noise_is_normalized_and_flagged(fixture_result):
    line = only(fixture_result, "900014")
    assert (line.stock_code, line.customer_id, line.country) == ("90004A", "90008", "United Kingdom")
    assert line.description == "SYNTHETIC PAPER CHAIN KIT GREEN"
    assert {"stock_code_normalized", "customer_id_float_suffix", "text_trimmed"} <= set(line.flags)


def test_extreme_quantity_is_flagged(fixture_result):
    assert "quantity_outlier" in only(fixture_result, "900015").flags
    assert "quantity_outlier" in only(fixture_result, "C900016").flags


def test_daylight_saving_edge_cases(fixture_result):
    gap = only(fixture_result, "900012")
    assert gap.invoice_ts_utc == datetime(2011, 3, 27, 1, 30, tzinfo=UTC)
    assert "nonexistent_local_time" in gap.flags
    overlap = only(fixture_result, "900013")
    assert overlap.invoice_ts_utc == datetime(2011, 10, 30, 0, 30, tzinfo=UTC)  # earlier (BST) instant
    assert "ambiguous_local_time" in overlap.flags


def test_local_business_date_across_year_boundary(fixture_result):
    assert only(fixture_result, "900017").invoice_date_local == date(2010, 12, 31)
    assert only(fixture_result, "900018").invoice_date_local == date(2011, 1, 1)


@pytest.mark.parametrize(
    "local, expected_utc, expected_flags",
    [
        (datetime(2010, 12, 1, 8, 26), datetime(2010, 12, 1, 8, 26, tzinfo=UTC), []),       # GMT
        (datetime(2011, 6, 1, 12, 0), datetime(2011, 6, 1, 11, 0, tzinfo=UTC), []),         # BST = UTC+1
        (datetime(2011, 3, 27, 1, 30), datetime(2011, 3, 27, 1, 30, tzinfo=UTC), ["nonexistent_local_time"]),
        (datetime(2011, 10, 30, 1, 30), datetime(2011, 10, 30, 0, 30, tzinfo=UTC), ["ambiguous_local_time"]),
    ],
    ids=["winter", "summer", "spring-gap", "autumn-overlap"],
)
def test_resolve_local_time(local, expected_utc, expected_flags):
    assert resolve_local_time(local, LONDON) == (expected_utc, expected_flags)


def test_every_emitted_flag_is_declared_in_the_contract(fixture_result):
    assert set(fixture_result.flag_counts()) <= CONTRACT.flags


# --- the malformed fixture: every staging rule rejects something ---

@pytest.fixture(scope="module")
def malformed_result(tmp_path_factory):
    return stage_bytes(tmp_path_factory.mktemp("bad"), fixtures.render_malformed_csv())


def test_malformed_fixture_rejects_each_rule(malformed_result):
    assert [l.invoice_no for l in malformed_result.accepted] == ["900501"]  # the control row
    by_record = {r.source_record_number: set(r.reasons) for r in malformed_result.rejected}
    for number, (label, _) in enumerate(fixtures.MALFORMED_ROWS, start=1):
        if number == 1:
            continue
        expected = label.split(" ")[0]
        if expected == "several":
            assert len(by_record[number]) >= 4
        else:
            assert expected in by_record[number], (number, label, by_record[number])


# Rules about the record's own text. invoice_after_file_received compares the
# record with its file's ingestion time instead, so it has its own test.
RECEIPT_RULES = {"invoice_after_file_received"}


def test_malformed_fixture_covers_every_declared_reject_reason(malformed_result):
    assert set(malformed_result.reason_counts()) == CONTRACT.reject_reasons - RECEIPT_RULES


def test_a_sale_dated_after_its_file_arrived_is_rejected():
    received = datetime(2011, 1, 10, 12, 0, tzinfo=UTC)
    row = ["950001", "90001", "SYNTHETIC RED HEART LANTERN", "1", "{}", "2.55", "90001", "United Kingdom"]
    typo = validate_record([*row[:4], "2031-01-10 11:00:00", *row[5:]], CONTRACT, received)
    assert typo[0] is None and typo[1] == ["invoice_after_file_received"]
    # Exactly at, or before, receipt is fine (11:59 UK time in January = 11:59 UTC).
    on_time = validate_record([*row[:4], "2011-01-10 11:59:00", *row[5:]], CONTRACT, received)
    assert on_time[0] is not None
    # No receipt time known (staging a loose file): the rule doesn't apply.
    assert validate_record([*row[:4], "2031-01-10 11:00:00", *row[5:]], CONTRACT)[0] is not None


def test_rejected_rows_keep_their_original_text(malformed_result):
    price_row = next(r for r in malformed_result.rejected if "invalid_unit_price" in r.reasons)
    assert price_row.raw["UnitPrice"] == "£1.25"
    extra = next(r for r in malformed_result.rejected if "wrong_field_count" in r.reasons)
    assert extra.raw["_extra_fields"] == ["EXTRA"]


def test_all_reasons_are_reported_together(malformed_result):
    row = next(r for r in malformed_result.rejected if r.raw.get("InvoiceNo") == "C900515")
    assert {"invalid_quantity", "invalid_invoice_date", "negative_price_not_adjustment",
            "invalid_customer_id"} <= set(row.reasons)


# --- identity across replays and corrections ---

def test_restaging_the_same_file_is_identical(tmp_path):
    first = stage_bytes(tmp_path, fixtures.render_csv(), "a.csv")
    second = stage_bytes(tmp_path, fixtures.render_csv(), "b.csv")
    assert first.accepted == second.accepted


def test_corrected_file_keeps_line_keys_but_gets_new_row_ids(tmp_path):
    original = stage_bytes(tmp_path, fixtures.render_csv(), "orig.csv", sha="11" * 32)
    corrected_bytes = fixtures.render_csv().replace(
        b"900011,90007,SYNTHETIC GLASS STAR CANDLE,3,", b"900011,90007,SYNTHETIC GLASS STAR CANDLE,4,"
    )
    corrected = stage_bytes(tmp_path, corrected_bytes, "fixed.csv", sha="22" * 32)

    before, after = only(original, "900011"), only(corrected, "900011")
    assert before.line_key == after.line_key == "900011|90007|1"
    assert before.source_row_id != after.source_row_id
    assert (before.quantity, after.quantity) == (3, 4)


def test_quoted_newline_does_not_shift_record_numbers(tmp_path):
    data = (
        b"InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country\n"
        b'900001,90001,"SYNTHETIC TWO\nLINES",1,2010-12-01 08:00:00,1.00,90001,United Kingdom\n'
        b"900002,90001,SYNTHETIC ONE LINE,1,2010-12-01 08:00:00,1.00,90001,United Kingdom\n"
    )
    result = stage_bytes(tmp_path, data)
    assert [l.source_record_number for l in result.accepted] == [1, 2]


# --- only accepted raw files are staged ---

def test_only_accepted_ingestions_can_be_staged(tmp_path):
    incoming = fixtures.write_fixture(tmp_path / "in" / "f.csv")
    raw = tmp_path / "raw"
    first = ingest_file(incoming, "online_retail_synthetic", raw, CONTRACTS)
    repeat = ingest_file(incoming, "online_retail_synthetic", raw, CONTRACTS)

    assert len(stage_ingestion(raw, first["ingestion_id"], CONTRACT).accepted) == 176
    with pytest.raises(StagingError, match="already stored by"):
        stage_ingestion(raw, repeat["ingestion_id"], CONTRACT)
    with pytest.raises(StagingError, match="no manifest record"):
        stage_ingestion(raw, "ing_nope", CONTRACT)


def test_preview_writes_decimals_as_text(tmp_path, fixture_result):
    summary = write_preview(fixture_result, tmp_path / "preview")
    assert summary["accepted"] == 176
    rows = [json.loads(l) for l in (tmp_path / "preview" / "accepted.jsonl").read_text().splitlines()]
    s12 = next(r for r in rows if r["invoice_no"] == "900011")
    assert s12["line_amount"] == "3.765"


def test_cli_stage_all_accepted(tmp_path, capsys):
    roots = ["--raw-root", str(tmp_path / "raw"), "--staging-root", str(tmp_path / "staging")]
    for path in (fixtures.write_fixture(tmp_path / "a.csv"), fixtures.write_malformed_fixture(tmp_path / "b.csv")):
        assert main(roots + ["ingest", "--source-name", "online_retail_synthetic", str(path)]) == 0
    assert main(roots + ["stage"]) == 0
    printed = capsys.readouterr().out
    assert "176 records → 176 accepted, 0 rejected" in printed
    assert "15 records → 1 accepted, 14 rejected" in printed
