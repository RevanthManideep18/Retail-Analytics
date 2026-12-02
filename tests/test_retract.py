"""Retracting a raw ingestion (ADR 0018): bytes kept, every layer stops using it."""

import json
import shutil
from decimal import Decimal

import duckdb
import pytest

from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.current import refresh_current
from retail_warehouse.ingest import IngestionError, Manifest, retract, verify_raw
from retail_warehouse.runner import retract_ingestion
from test_runner import _csv, drop, make_paths, runner, stage, template  # noqa: F401  (template is a fixture)

BASELINE_NET = Decimal("12491.355")  # the template's published net sales


@pytest.fixture
def base(template, tmp_path):
    copy = tmp_path / "pipeline"
    shutil.copytree(template, copy)
    return copy


def ingestion_of(base, filename: str) -> str:
    records = Manifest(make_paths(base).raw / "manifest.jsonl").records()
    return next(r["ingestion_id"] for r in records if r["original_filename"] == filename and r["status"] != "duplicate_ingestion")


def net_sales(base) -> Decimal:
    con = duckdb.connect(str(make_paths(base).warehouse), read_only=True)
    try:
        return con.execute("SELECT sum(net_sales_exact) FROM main_marts.mart_sales_monthly").fetchone()[0]
    finally:
        con.close()


def test_a_retracted_delivery_disappears_from_every_layer_but_its_bytes_stay(base):
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    assert runner(base).run().status == "succeeded"
    assert net_sales(base) != BASELINE_NET
    target = ingestion_of(base, fixtures.delivery_filename("01"))
    sha16 = next(r["sha256"] for r in Manifest(paths.raw / "manifest.jsonl").records()
                 if r["ingestion_id"] == target)[:16]

    result = retract_ingestion(paths, target, "sent to the wrong environment")
    assert result["retracts"] == target and result["staging_removed"]
    assert not list(paths.staging.rglob(f"part-{sha16}.parquet"))  # derived data removed
    [record] = [r for r in Manifest(paths.raw / "manifest.jsonl").records() if r["ingestion_id"] == target]
    assert (record["status"], record["status_before_retraction"]) == ("retracted", "accepted")
    assert verify_raw(paths.raw) == []  # the bytes are still there and still verify

    after = runner(base).run()
    assert after.status == "needs_attention"  # October was a past month and it changed
    assert any(n.startswith("past months restated: 2011-10") for n in after.notices)
    assert net_sales(base) == BASELINE_NET  # exactly as if it had never arrived
    assert stage(after, "reconcile").status == "succeeded"
    assert "sent to the wrong environment" in paths.report.read_text()  # the report says so


def test_incremental_refresh_rebuilds_in_full_when_a_used_file_is_retracted(base):
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    runner(base, refresh_mode="incremental").run()
    retract_ingestion(paths, ingestion_of(base, fixtures.delivery_filename("01")), "test")
    result = refresh_current(paths.staging, paths.current, paths.raw, mode="incremental")
    assert result.mode == "full"  # not "up_to_date": its rows could be in any month


def test_the_same_bytes_delivered_again_stay_retracted(base):
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    runner(base).run()
    target = ingestion_of(base, fixtures.delivery_filename("01"))
    retract_ingestion(paths, target, "test")
    runner(base).run()
    drop(base, "online_retail_synthetic", "resent.csv",
         (base / "inbox" / "online_retail_synthetic" / "_ingested").glob(f"*_{fixtures.delivery_filename('01')}")
         .__next__().read_bytes())
    again = runner(base).run()
    assert any(f"identical to retracted ingestion {target}" in n for n in again.notices)
    assert net_sales(base) == BASELINE_NET


def test_retracting_the_wrong_source_recovers_from_a_mixed_load(base):
    # Runbook A8: real-labelled rows dropped into a synthetic pipeline.
    paths = make_paths(base)
    drop(base, "uci_online_retail", "looks_real.csv", _csv([
        "536999,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,2011-11-03 08:26:00,2.55,17850,United Kingdom",
    ]))
    assert stage(runner(base).run(), "reconcile").status == "failed"
    retract_ingestion(paths, ingestion_of(base, "looks_real.csv"), "real data in the synthetic folder")
    assert runner(base).run().status == "succeeded"
    assert net_sales(base) == BASELINE_NET


def test_a_retracted_customer_feed_file_leaves_dim_customer(base):
    paths = make_paths(base)
    target = ingestion_of(base, fixtures.customer_changes_filename("02"))
    retract_ingestion(paths, target, "feed file sent twice by mistake")
    runner(base).run()
    con = duckdb.connect(str(paths.warehouse), read_only=True)
    try:
        used = con.execute("SELECT count(*) FROM main_staging.stg_customer_changes WHERE ingestion_id = ?",
                           [target]).fetchone()[0]
        kept = con.execute("SELECT count(*) FROM main_staging.stg_customer_changes").fetchone()[0]
    finally:
        con.close()
    assert used == 0 and kept > 0  # only that file is out


def test_only_accepted_ingestions_can_be_retracted_and_only_once(base):
    raw = make_paths(base).raw
    with pytest.raises(IngestionError, match="no ingestion"):
        retract(raw, "ing_nope", "x")
    target = ingestion_of(base, "online_retail_synthetic_v1.csv")
    with pytest.raises(IngestionError, match="needs a reason"):
        retract(raw, target, "  ")
    retract(raw, target, "first")
    with pytest.raises(IngestionError, match="already retracted"):
        retract(raw, target, "second")
    lines = [json.loads(line) for line in (raw / "manifest.jsonl").read_text().splitlines()]
    assert sum(1 for line in lines if line.get("record_type") == "retraction") == 1  # append-only, once


def test_cli_retract_and_manifest(base, capsys):
    paths = make_paths(base)
    args = ["--raw-root", str(paths.raw), "--staging-root", str(paths.staging), "--current-root",
            str(paths.current), "--warehouse-path", str(paths.warehouse), "--runs-root", str(paths.runs)]
    target = ingestion_of(base, "online_retail_synthetic_malformed_v1.csv")
    assert main(args + ["retract", target, "--reason", "test file"]) == 0
    assert main(args + ["retract", target, "--reason", "again"]) == 1
    assert main(args + ["manifest", "--ids"]) == 0
    out = capsys.readouterr().out
    assert "retracted" in out and target in out and "test file" in out
