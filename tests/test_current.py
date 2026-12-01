"""Incremental current layer: watermark + lookback, corrections, pending backfill, verify."""

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.current import (
    RefreshError,
    RefreshState,
    current_lines_sql,
    parse_backfill_range,
    refresh_current,
    verify_current,
)
from retail_warehouse.ingest import ingest_file
from retail_warehouse.stage import StagingContract, stage_ingestion
from retail_warehouse.staging_store import write_staging

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
CONTRACT_PATH = CONTRACTS / "sales_line_staging.v1.json"
CONTRACT = StagingContract.load(CONTRACT_PATH)
SOURCE = "online_retail_synthetic"


class Pipeline:
    """Ingest + stage + refresh against temp folders."""

    def __init__(self, base: Path):
        self.base = base
        self.raw, self.staging, self.current = base / "raw", base / "staging", base / "current"

    def land(self, path: Path) -> None:
        record = ingest_file(path, SOURCE, self.raw, CONTRACTS)
        write_staging(stage_ingestion(self.raw, record["ingestion_id"], CONTRACT), self.staging, CONTRACT_PATH)

    def land_rows(self, name: str, rows: list[list[str]]) -> None:
        path = self.base / "in" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        lines = [",".join(fixtures.HEADER)] + [",".join(r) for r in rows]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.land(path)

    def land_initial(self) -> None:
        self.land(fixtures.write_fixture(self.base / "in" / "main.csv"))
        self.land(fixtures.write_malformed_fixture(self.base / "in" / "malformed.csv"))

    def land_delivery(self, name: str) -> None:
        self.land(fixtures.write_delivery(name, self.base / "in" / fixtures.delivery_filename(name)))

    def refresh(self, **kwargs):
        return refresh_current(self.staging, self.current, self.raw, **kwargs)

    def verify(self):
        return verify_current(self.staging, self.current, self.raw)

    def query(self, sql: str):
        con = duckdb.connect()
        try:
            con.execute("SET TimeZone = 'UTC'")
            return con.execute(sql.replace("CURRENT", current_lines_sql(self.current))).fetchall()
        finally:
            con.close()

    def month_hashes(self) -> dict[str, str]:
        return {
            p.parent.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((self.current / "sales_lines").glob("*/data.parquet"))
        }


@pytest.fixture
def pipe(tmp_path):
    p = Pipeline(tmp_path)
    p.land_initial()
    return p


def test_first_refresh_is_full_and_sets_the_watermark(pipe):
    result = pipe.refresh()
    assert result.mode == "full"
    assert result.months_rebuilt == {"2010-12": 110, "2011-01": 65, "2011-03": 1, "2011-10": 1}
    assert result.watermark_after == "2011-10-30"
    assert result.pending_backfill == {}
    assert pipe.verify() == []


def test_on_time_and_slightly_late_rows_are_picked_up_inside_the_window(pipe):
    pipe.refresh()
    before = pipe.month_hashes()
    pipe.land_delivery("01")
    result = pipe.refresh()

    assert result.mode == "incremental"
    assert result.window_start == "2011-10-23"  # watermark 2011-10-30 minus 7 days
    assert result.months_rebuilt == {"2011-10": 2, "2011-11": 3}
    assert result.watermark_after == "2011-11-02"
    assert result.pending_backfill == {}
    # 900603 is dated 2011-10-28: late, but inside the lookback window.
    assert pipe.query("SELECT invoice_month FROM CURRENT WHERE invoice_no = '900603'") == [("2011-10",)]
    # Months outside the window weren't touched at all.
    after = pipe.month_hashes()
    for month in ("invoice_month=2010-12", "invoice_month=2011-01", "invoice_month=2011-03"):
        assert after[month] == before[month]
    assert pipe.verify() == []


def test_changes_older_than_the_window_become_pending_backfill(pipe):
    pipe.refresh()
    pipe.land_delivery("01")
    pipe.refresh()
    pipe.land_delivery("02")
    result = pipe.refresh()

    assert result.months_rebuilt == {"2011-10": 2, "2011-11": 4}
    assert result.pending_backfill == {
        "2010-12": {"new_rows": 2, "superseded_rows": 3},  # corrected invoice 900001
        "2011-01": {"new_rows": 1, "superseded_rows": 0},  # very late invoice 900605
    }
    # The correction inside the window is already published...
    assert pipe.query("SELECT quantity FROM CURRENT WHERE invoice_no = '900602'") == [(15,)]
    # ...but the old version of 900001 is still there, and 900605 is missing.
    assert len(pipe.query("SELECT * FROM CURRENT WHERE invoice_no = '900001'")) == 3
    assert pipe.query("SELECT * FROM CURRENT WHERE invoice_no = '900605'") == []

    diffs = {d["invoice_month"]: d for d in pipe.verify()}
    assert set(diffs) == {"2010-12", "2011-01"}
    assert (diffs["2010-12"]["missing_rows"], diffs["2010-12"]["extra_rows"]) == (2, 3)
    assert diffs["2010-12"]["published_amount"] - diffs["2010-12"]["expected_amount"] == Decimal("11.700")
    # Row counts alone would hide the problem: both sides have 175 rows.
    assert sum(d["expected_rows"] for d in diffs.values()) == sum(d["published_rows"] for d in diffs.values())


def test_corrections_are_described_line_by_line(pipe):
    pipe.refresh()
    pipe.land_delivery("01")
    pipe.refresh()
    pipe.land_delivery("02")
    changes = {(c["line_key"], c["change"]): c for c in pipe.refresh().corrections}
    assert set(changes) == {
        ("900001|90005|1", "removed"),
        ("900001|90007|1", "changed"),
        ("900602|90003|1", "changed"),
    }
    assert changes[("900001|90007|1", "changed")]["old_quantity"] == 12
    assert changes[("900001|90007|1", "changed")]["new_quantity"] == 24
    assert changes[("900602|90003|1", "changed")]["new_amount"] == "29.250"


def test_pending_backfill_is_remembered_until_a_bounded_backfill_clears_it(pipe):
    pipe.refresh()
    pipe.land_delivery("01")
    pipe.refresh()
    pipe.land_delivery("02")
    pipe.refresh()

    again = pipe.refresh()  # nothing new: a no-op that still reports what's pending
    assert again.mode == "up_to_date"
    assert set(again.pending_backfill) == {"2010-12", "2011-01"}

    partial = pipe.refresh(mode="backfill", backfill=("2011-01", "2011-01"))
    assert partial.months_rebuilt == {"2011-01": 66}
    assert set(partial.pending_backfill) == {"2010-12"}

    done = pipe.refresh(mode="backfill", backfill=("2010-12", "2010-12"))
    assert done.pending_backfill == {}
    assert done.watermark_after == "2011-11-05"  # a backfill never moves the watermark
    assert pipe.verify() == []
    assert pipe.query("SELECT stock_code, quantity FROM CURRENT WHERE invoice_no = '900001' ORDER BY 1") == [
        ("90001", 6), ("90007", 24),
    ]


def test_incremental_plus_backfill_equals_a_full_rebuild(tmp_path):
    incremental = Pipeline(tmp_path / "a")
    incremental.land_initial()
    incremental.refresh()
    for name in ("01", "02"):
        incremental.land_delivery(name)
        incremental.refresh()
    incremental.refresh(mode="backfill", backfill=("2010-12", "2011-01"))

    full = Pipeline(tmp_path / "b")
    full.land_initial()
    full.land_delivery("01")
    full.land_delivery("02")
    full.refresh()

    # Not byte-identical across two pipelines: each has its own ingestion_id
    # (it contains the ingestion time). Every other column must match.
    sql = "SELECT * EXCLUDE (ingestion_id) FROM CURRENT ORDER BY source_row_id"
    assert incremental.month_hashes().keys() == full.month_hashes().keys()
    assert incremental.query(sql) == full.query(sql)


def test_rerun_after_a_crash_before_the_state_was_saved_is_safe(pipe):
    pipe.refresh()
    pipe.land_delivery("01")
    old_state = RefreshState.path(pipe.current).read_bytes()
    pipe.refresh()
    first = pipe.month_hashes()
    # Simulate a crash after the month files were written but before the
    # state was saved: the next run sees delivery 01 as new again.
    RefreshState.path(pipe.current).write_bytes(old_state)
    result = pipe.refresh()
    assert result.mode == "incremental"
    assert pipe.month_hashes() == first
    assert pipe.verify() == []


BAD_900013 = ["900013", "90002", "SYNTHETIC WHITE TEA CUP", "four", "2011-10-30 01:30:00", "1.25", "90009", "Netherlands"]
GOOD_900013 = ["900013", "90002", "SYNTHETIC WHITE TEA CUP", "6", "2011-10-30 01:30:00", "1.25", "90009", "Netherlands"]


def test_a_rejected_correction_keeps_the_last_valid_version_and_is_reported(pipe):
    pipe.refresh()
    before = pipe.month_hashes()
    pipe.land_rows("bad_correction.csv", [BAD_900013])
    result = pipe.refresh()

    # The old, valid version stays published, untouched.
    assert pipe.query("SELECT quantity FROM CURRENT WHERE invoice_no = '900013'") == [(4,)]
    assert pipe.month_hashes() == before
    assert result.corrections == []
    [unresolved] = result.unresolved_corrections
    assert unresolved["invoice_no"] == "900013"
    assert unresolved["invoice_month"] == "2011-10"
    assert unresolved["published_amount"] == "5.000"
    assert unresolved["rejected_record_numbers"] == [1]
    assert unresolved["reasons"] == ["invalid_quantity"]
    assert RefreshState.load(pipe.current).unresolved_corrections == result.unresolved_corrections
    assert pipe.verify() == []


def test_an_unresolved_correction_clears_when_a_valid_version_arrives(pipe):
    pipe.refresh()
    pipe.land_rows("bad_correction.csv", [BAD_900013])
    assert pipe.refresh().unresolved_corrections
    pipe.land_rows("fixed_correction.csv", [GOOD_900013])
    result = pipe.refresh()

    assert result.unresolved_corrections == []
    assert [(c["change"], c["old_quantity"], c["new_quantity"]) for c in result.corrections] == [("changed", 4, 6)]
    assert pipe.query("SELECT quantity FROM CURRENT WHERE invoice_no = '900013'") == [(6,)]
    assert pipe.verify() == []


def test_invoices_with_no_valid_version_are_rejects_not_unresolved_corrections(pipe):
    # The malformed file's invoices (900502...) were never valid: nothing to fall back to.
    result = pipe.refresh()
    assert result.unresolved_corrections == []
    assert pipe.query("SELECT * FROM CURRENT WHERE invoice_no = '900502'") == []


def test_the_watermark_never_moves_backward(pipe):
    pipe.refresh()
    # A correction moves the newest invoice (900013, 2011-10-30) back to March.
    pipe.land_rows("moved.csv", [
        ["900013", "90002", "SYNTHETIC WHITE TEA CUP", "4", "2011-03-01 10:00:00", "1.25", "90009", "Netherlands"],
    ])
    result = pipe.refresh()
    assert result.watermark_after == "2011-10-30"
    assert result.pending_backfill == {"2011-03": {"new_rows": 1, "superseded_rows": 0}}
    assert result.months_removed == ["2011-10"]


def test_full_refresh_clears_pending_backfill(pipe):
    pipe.refresh()
    pipe.land_delivery("01")
    pipe.refresh()
    pipe.land_delivery("02")
    assert pipe.refresh().pending_backfill
    result = pipe.refresh(mode="full")
    assert result.pending_backfill == {}
    assert pipe.verify() == []


@pytest.mark.parametrize("start,end,message", [
    ("2011-02", "2011-01", "backwards"),
    ("2011-13", "2011-13", "YYYY-MM"),
    ("2011/01", "2011-02", "YYYY-MM"),
    ("2009-01", "2011-01", "limit 24"),
])
def test_backfill_range_must_be_valid_and_bounded(start, end, message):
    with pytest.raises(RefreshError, match=message):
        parse_backfill_range(start, end)


def test_backfill_before_any_full_refresh_is_refused(pipe):
    with pytest.raises(RefreshError, match="full refresh"):
        pipe.refresh(mode="backfill", backfill=("2010-12", "2010-12"))


def test_cli_exit_codes_and_incremental_stage(tmp_path, capsys):
    roots = ["--raw-root", str(tmp_path / "raw"), "--staging-root", str(tmp_path / "staging"),
             "--current-root", str(tmp_path / "current")]
    inputs = [
        fixtures.write_fixture(tmp_path / "in" / "main.csv"),
        fixtures.write_delivery("01", tmp_path / "in" / "d1.csv"),
    ]
    for path in inputs:
        assert main(roots + ["ingest", "--source-name", SOURCE, str(path)]) == 0
    assert main(roots + ["stage"]) == 0
    assert main(roots + ["stage"]) == 0
    assert "nothing new to stage" in capsys.readouterr().out

    assert main(roots + ["refresh-current"]) == 0
    assert main(roots + ["ingest", "--source-name", SOURCE,
                         str(fixtures.write_delivery("02", tmp_path / "in" / "d2.csv"))]) == 0
    assert main(roots + ["stage"]) == 0
    assert main(roots + ["refresh-current"]) == 3  # worked, but backfill pending
    assert main(roots + ["verify-current"]) == 1
    assert main(roots + ["refresh-current", "--backfill-from", "2010-12"]) == 1  # needs both ends
    assert main(roots + ["refresh-current", "--backfill-from", "2010-12", "--backfill-to", "2011-01"]) == 0
    assert main(roots + ["verify-current"]) == 0
    bad = tmp_path / "in" / "bad.csv"
    bad.write_text(",".join(fixtures.HEADER) + "\n" + ",".join(BAD_900013) + "\n", encoding="utf-8")
    assert main(roots + ["ingest", "--source-name", SOURCE, str(bad)]) == 0
    assert main(roots + ["stage"]) == 0
    assert main(roots + ["refresh-current"]) == 3  # unresolved correction needs a person
    assert "UNRESOLVED CORRECTIONS" in capsys.readouterr().out

    log = [json.loads(line) for line in (tmp_path / "current" / "refresh_log.jsonl").read_text().splitlines()]
    assert [entry["mode"] for entry in log] == ["full", "incremental", "backfill", "incremental"]
