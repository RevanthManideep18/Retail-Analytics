"""Milestone 9: the runner: stages, retries, safe publish, schema checks, lock."""

import hashlib
import json
import shutil
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from pipeline_helpers import CONTRACT_PATH, CONTRACTS, ROOT
from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.dbt_runner import DBT_PROJECT_DIR
from retail_warehouse.runner import (
    Paths, RunLock, RunLocked, Runner, StageFailed, TransientError, diff_columns,
)


def make_paths(base: Path) -> Paths:
    return Paths(
        inbox=base / "inbox", raw=base / "raw", staging=base / "staging", current=base / "current",
        warehouse=base / "warehouse" / "retail.duckdb", runs=base / "runs", report=base / "report.md",
        contracts=CONTRACTS, staging_contract=CONTRACT_PATH,
    )


def drop(base: Path, source: str, filename: str, content: bytes | None = None) -> None:
    folder = base / "inbox" / source
    folder.mkdir(parents=True, exist_ok=True)
    if content is None:
        shutil.copy(ROOT / "data" / "fixtures" / filename, folder / filename)
    else:
        (folder / filename).write_bytes(content)


def drop_initial(base: Path) -> None:
    for name in ("online_retail_synthetic_v1.csv", "online_retail_synthetic_malformed_v1.csv"):
        drop(base, "online_retail_synthetic", name)
    for name in fixtures.CUSTOMER_CHANGES:
        drop(base, "customer_changes_synthetic", fixtures.customer_changes_filename(name))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def runner(base: Path, **kwargs) -> Runner:
    kwargs.setdefault("settle_seconds", 0)  # tests write files and run at once
    return Runner(make_paths(base), backoff_seconds=0, sleep=lambda _: None, **kwargs)


@pytest.fixture(scope="module")
def template(tmp_path_factory):
    """One successful first run; tests copy it instead of re-running everything."""
    base = tmp_path_factory.mktemp("published")
    drop_initial(base)
    record = runner(base).run()
    assert record.status == "succeeded", [s.error for s in record.stages if s.error]
    return base


@pytest.fixture
def base(template, tmp_path):
    copy = tmp_path / "pipeline"
    shutil.copytree(template, copy)
    return copy


def stage(record, name):
    return next(s for s in record.stages if s.name == name)


def test_first_run_runs_every_stage_and_records_it(template):
    paths = make_paths(template)
    [run_dir] = [p for p in paths.runs.iterdir() if p.is_dir()]
    record = json.loads((run_dir / "run.json").read_text())
    assert record["status"] == "succeeded"
    assert [(s["name"], s["status"]) for s in record["stages"]] == [
        (name, "succeeded") for name in
        ["ingest", "stage", "refresh_current", "dbt_build", "reconcile", "restatement_check", "schema_check",
         "publish", "report"]
    ]
    metrics = {s["name"]: s["metrics"] for s in record["stages"]}
    assert metrics["ingest"]["accepted"] == 4  # 2 sales files + 2 customer-change files
    assert metrics["reconcile"]["fact_rows"] == 177
    assert metrics["dbt_build"]["dbt_warn"] == 4
    assert paths.warehouse.exists() and paths.report.exists()
    assert not list((paths.warehouse.parent / "candidates").iterdir())  # the candidate became the warehouse
    # Inbox files are moved aside once the raw layer has their bytes.
    assert not list((paths.inbox / "online_retail_synthetic").glob("*.csv"))
    assert len(list((paths.inbox / "online_retail_synthetic" / "_ingested").glob("*.csv"))) == 2
    assert len((paths.runs / "runs.jsonl").read_text().splitlines()) == 1
    assert len((paths.runs / "metrics.jsonl").read_text().splitlines()) == 9


def test_a_known_pending_backfill_publishes_but_needs_attention(base):
    # Incremental mode (an option since ADR 0015): the watermark can't see December.
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    assert runner(base, refresh_mode="incremental").run().status == "succeeded"
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("02"))
    before = sha(paths.warehouse)
    record = runner(base, refresh_mode="incremental").run()
    assert record.status == "needs_attention" and record.exit_code == 3
    assert any("pending backfill: 2010-12, 2011-01" in n for n in record.notices)
    assert sha(paths.warehouse) != before  # the new data WAS published


def test_transient_errors_are_retried_with_backoff(base, monkeypatch):
    calls, delays = [], []
    original = Runner._stage_refresh_current

    def flaky(self, record):
        calls.append(1)
        if len(calls) < 3:
            raise TransientError("database is locked")
        return original(self, record)

    monkeypatch.setattr(Runner, "_stage_refresh_current", flaky)
    r = Runner(make_paths(base), backoff_seconds=0.5, sleep=delays.append, settle_seconds=0)
    record = r.run()
    assert record.status == "succeeded"
    assert stage(record, "refresh_current").attempts == 3
    assert delays == [0.5, 1.0]  # exponential backoff


def test_permanent_errors_are_not_retried_and_nothing_is_published(base, monkeypatch):
    paths = make_paths(base)
    before = (sha(paths.warehouse), sha(paths.report))

    def broken(self, record):
        raise StageFailed("contract violated")

    monkeypatch.setattr(Runner, "_stage_refresh_current", broken)
    record = runner(base).run()
    assert record.status == "failed" and record.exit_code == 1
    assert stage(record, "refresh_current").attempts == 1
    assert [s.status for s in record.stages[3:]] == ["skipped"] * 6
    assert (sha(paths.warehouse), sha(paths.report)) == before


def test_retries_give_up_after_max_attempts(base, monkeypatch):
    def always_locked(self, record):
        raise TransientError("still locked")

    monkeypatch.setattr(Runner, "_stage_stage", always_locked)
    record = runner(base, max_attempts=3).run()
    assert stage(record, "stage").attempts == 3
    assert "gave up after 3 attempts" in stage(record, "stage").error


def _broken_project(tmp_path: Path, edit) -> Path:
    project = tmp_path / "dbt_project"
    shutil.copytree(DBT_PROJECT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
    edit(project)
    return project


def test_a_failed_dbt_build_leaves_the_published_warehouse_alone(base, tmp_path, monkeypatch):
    paths = make_paths(base)
    before = (sha(paths.warehouse), sha(paths.report))

    def change_a_type(project):
        model = project / "models" / "staging" / "stg_sales_lines.sql"
        model.write_text(model.read_text().replace("    quantity,\n", "    quantity::bigint as quantity,\n", 1))

    monkeypatch.setenv("RW_DBT_PROJECT_DIR", str(_broken_project(tmp_path, change_a_type)))
    record = runner(base).run()
    assert record.status == "failed"
    assert stage(record, "dbt_build").status == "failed"
    assert "stg_sales_lines" in stage(record, "dbt_build").error
    assert (sha(paths.warehouse), sha(paths.report)) == before  # readers still see the last good build
    assert paths.candidate(record.run_id).exists()  # kept for debugging


def _drop_mart_column(project: Path) -> None:
    sql = project / "models" / "marts" / "mart_sales_monthly.sql"
    sql.write_text(sql.read_text().replace("    m.days_in_month,\n", "", 1))
    yml = project / "models" / "marts" / "_marts.yml"
    yml.write_text(yml.read_text().replace("      - {name: days_in_month, data_type: bigint}\n", "", 1))


def test_a_breaking_mart_change_is_blocked_unless_allowed(base, tmp_path, monkeypatch):
    paths = make_paths(base)
    before = sha(paths.warehouse)
    monkeypatch.setenv("RW_DBT_PROJECT_DIR", str(_broken_project(tmp_path, _drop_mart_column)))

    blocked = runner(base).run()
    assert stage(blocked, "schema_check").status == "failed"
    assert "main_marts.mart_sales_monthly.days_in_month" in stage(blocked, "schema_check").error
    assert sha(paths.warehouse) == before

    allowed = runner(base, allow_schema_change=True).run()
    assert allowed.status == "needs_attention"
    assert sha(paths.warehouse) != before
    log = [json.loads(line) for line in (paths.runs / "schema_changes.jsonl").read_text().splitlines()]
    assert log[-1]["removed"] == ["main_marts.mart_sales_monthly.days_in_month"]


def test_diff_columns_separates_added_removed_and_retyped():
    old = {"m.t.a": "INTEGER", "m.t.b": "VARCHAR"}
    new = {"m.t.a": "BIGINT", "m.t.c": "DATE"}
    assert diff_columns(old, new) == {
        "added": ["m.t.c"], "removed": ["m.t.b"], "type_changed": ["m.t.a (INTEGER -> BIGINT)"],
    }


def test_a_file_with_an_unknown_layout_is_kept_and_reported(base):
    drop(base, "online_retail_synthetic", "renamed_columns.csv",
         b"Invoice,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country\n")
    record = runner(base).run()
    assert record.status == "needs_attention"
    assert any("renamed_columns.csv was rejected_schema" in n for n in record.notices)
    log = [json.loads(line) for line in (make_paths(base).runs / "schema_changes.jsonl").read_text().splitlines()]
    assert log[-1]["layer"] == "raw" and log[-1]["file"] == "renamed_columns.csv"


def test_a_live_lock_blocks_a_second_run_and_a_stale_one_is_taken_over(base):
    lock = make_paths(base).runs / ".lock"
    with RunLock(lock, "run_a"):
        with pytest.raises(RunLocked, match="run_a"):
            runner(base).run()
    lock.write_text(json.dumps({"pid": 999_999_999, "run_id": "crashed"}))  # no such process
    record = runner(base).run()
    assert record.status == "needs_attention"  # published, but why did "crashed" die?
    assert any("took over the lock of crashed" in n for n in record.notices)
    assert not lock.exists()


def test_cli_run_runs_and_run_status(base, capsys):
    paths = make_paths(base)
    args = ["--raw-root", str(paths.raw), "--staging-root", str(paths.staging),
            "--current-root", str(paths.current), "--warehouse-path", str(paths.warehouse),
            "--runs-root", str(paths.runs)]
    assert main(args + ["run", "--inbox", str(paths.inbox), "--report-out", str(paths.report)]) == 0
    assert main(args + ["runs"]) == 0
    assert main(args + ["run-status"]) == 0
    out = capsys.readouterr().out
    assert "succeeded" in out and "publish" in out


def test_a_clean_delivery_without_the_customer_feed_still_builds(tmp_path):
    # Found by the benchmark and the real UCI data: with zero rejected rows
    # and no customer-change files, dbt's sources matched no files and the
    # build failed. Staging now always writes a (possibly empty) rejected
    # part, and dbt reads a header-only feed file when none exists.
    drop(tmp_path, "online_retail_synthetic", fixtures.delivery_filename("01"))
    record = runner(tmp_path).run()
    assert record.status == "succeeded", [s.error for s in record.stages if s.error]
    assert stage(record, "stage").metrics["rejected"] == 0
    assert stage(record, "dbt_build").metrics.get("dbt_error", 0) == 0


def test_relative_paths_still_put_dbt_results_in_the_run_folder(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    drop(tmp_path, "online_retail_synthetic", fixtures.delivery_filename("01"))
    relative = Paths(**{k: (Path(v).relative_to(tmp_path) if Path(v).is_relative_to(tmp_path) else v)
                        for k, v in vars(make_paths(tmp_path)).items()})
    record = Runner(relative, backoff_seconds=0, sleep=lambda _: None, settle_seconds=0).run()
    assert stage(record, "dbt_build").metrics.get("dbt_pass", 0) > 0  # run_results.json was found
    assert (tmp_path / "runs" / record.run_id / "dbt_target" / "run_results.json").exists()


def test_full_rebuild_applies_late_corrections_and_names_the_restated_months(base):
    # The default since ADR 0015: no pending backfill, the December
    # correction is applied at once, and the change to past months is a
    # notice with before and after instead of a silent restatement.
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    first = runner(base).run()
    assert first.status == "succeeded", first.notices  # 28 Oct is in the latest published month: not a restatement
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("02"))
    record = runner(base).run()
    assert record.status == "needs_attention"
    [notice] = record.notices
    assert notice.startswith("past months restated: 2010-12 net sales £") and "2011-01" in notice
    assert stage(record, "refresh_current").metrics["mode"] == "full"
    assert stage(record, "reconcile").metrics["net_sales"] == "12574.905"  # same as incremental + backfill
    logged = [json.loads(line) for line in (paths.runs / "restatements.jsonl").read_text().splitlines()]
    assert [m["month"] for m in logged[-1]["months"]] == ["2010-12", "2011-01"]


def _csv(rows: list[str]) -> bytes:
    return (",".join(fixtures.HEADER) + "\n" + "\n".join(rows) + "\n").encode()


def test_document_type_and_line_type_classify_each_line(base):
    # Milestone 10 review: the C prefix says what the DOCUMENT is; the stock
    # code says what the LINE is. Only product lines on C invoices are
    # cancellations; fees, vouchers and unknown codes stay out of net sales.
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", "mixed_lines.csv", _csv([
        "C950101,AMAZONFEE,AMAZON FEE,-1,2011-11-03 10:00:00,500.00,,United Kingdom",
        "C950102,POST,POSTAGE,-1,2011-11-03 10:05:00,18.00,90001,United Kingdom",
        "950103,GIFT_0001_50,GIFT VOUCHER 50,1,2011-11-03 10:10:00,42.55,90001,United Kingdom",
        "950103,90001,SYNTHETIC RED HEART LANTERN,2,2011-11-03 10:10:00,2.55,90001,United Kingdom",
        "C950104,D,Discount,-1,2011-11-03 10:15:00,5.00,90001,United Kingdom",
        "C950105,Q,MYSTERY CREDIT,-1,2011-11-03 10:20:00,30.00,,United Kingdom",
    ]))
    record = runner(base).run()
    assert record.status == "needs_attention"
    assert record.notices == [
        "unclassified stock codes: Q (1 line(s), £-30.000, kept out of net sales; see unclassified_stock_codes)"
    ]
    con = duckdb.connect(str(paths.warehouse), read_only=True)
    try:
        categories = dict(con.execute(
            "SELECT invoice_no, list(line_category ORDER BY line_category) FROM main_warehouse.fct_sales_lines "
            "WHERE invoice_no LIKE '%9501%' GROUP BY 1").fetchall())
        november = con.execute(
            "SELECT product_sales_gbp, service_charges_gbp, discounts_gbp, cancellations_gbp, net_sales_gbp, "
            "fees_gbp, gift_vouchers_gbp, unclassified_gbp FROM main_marts.mart_sales_monthly "
            "WHERE year_month = '2011-11'").fetchone()
        exceptions = con.execute("SELECT stock_code, lines FROM main_warehouse.unclassified_stock_codes").fetchall()
    finally:
        con.close()
    assert categories == {
        "C950101": ["fee"], "C950102": ["service_refund"], "950103": ["gift_voucher", "product_sale"],
        "C950104": ["discount"], "C950105": ["unclassified"],
    }
    D = Decimal
    assert november == (D("5.10"), D("-18.00"), D("-5.00"), D("0.00"), D("-17.90"),
                        D("-500.00"), D("42.55"), D("-30.00"))
    assert exceptions == [("Q", 1)]


def test_material_unclassified_lines_block_publishing(base):
    paths = make_paths(base)
    before = sha(paths.warehouse)
    drop(base, "online_retail_synthetic", "mystery.csv", _csv([
        "950201,XYZ,MYSTERY ITEM,1,2011-11-03 11:00:00,500.00,90001,United Kingdom",
    ]))
    record = runner(base).run()
    assert record.status == "failed" and stage(record, "reconcile").status == "failed"
    assert "unclassified lines within materiality" in stage(record, "reconcile").error
    assert sha(paths.warehouse) == before  # £500 unknown vs £125 limit: the headline can't be trusted


def test_a_file_still_arriving_is_left_for_the_next_run(base):
    # Milestone 9 review: a half-copied file could be cut inside a number.
    import os
    import time
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", fixtures.delivery_filename("01"))
    waiting = paths.inbox / "online_retail_synthetic" / fixtures.delivery_filename("01")
    first = runner(base, settle_seconds=60).run()
    metrics = stage(first, "ingest").metrics
    assert (metrics["still_arriving"], metrics.get("accepted", 0)) == (1, 0)
    assert waiting.exists()  # untouched: not ingested, not moved
    old = time.time() - 120
    os.utime(waiting, (old, old))  # the copy finished two minutes ago
    second = runner(base, settle_seconds=60).run()
    assert stage(second, "ingest").metrics["accepted"] == 1 and not waiting.exists()


def test_only_the_newest_failed_candidates_are_kept(base):
    import os
    folder = make_paths(base).warehouse.parent / "candidates"
    for age in range(5):  # five failed runs, oldest last
        old = folder / f"run_old_{age}.duckdb"
        old.write_bytes(b"failed candidate")
        os.utime(old, (1_000_000 - age, 1_000_000 - age))
    record = runner(base).run()
    assert record.status == "succeeded"  # its own candidate became the warehouse
    assert sorted(p.name for p in folder.iterdir()) == ["run_old_0.duckdb", "run_old_1.duckdb", "run_old_2.duckdb"]
    assert sorted(record.pruned_candidates) == ["run_old_3.duckdb", "run_old_4.duckdb"]


def test_mixed_synthetic_and_real_sales_block_publishing(base):
    # Every total reconciles; the numbers still mean nothing.
    paths = make_paths(base)
    before = sha(paths.warehouse)
    drop(base, "uci_online_retail", "looks_real.csv", _csv([
        "536999,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,2011-11-03 08:26:00,2.55,17850,United Kingdom",
    ]))
    record = runner(base).run()
    assert stage(record, "reconcile").status == "failed"
    assert "synthetic (online_retail_synthetic) and real (uci_online_retail) sales are mixed" in stage(record, "reconcile").error
    assert sha(paths.warehouse) == before


def test_only_exact_mirror_cancellations_within_the_hour_are_reversed_orders(base):
    # ADR 0016: narrow on purpose; anything less exact stays a cancellation.
    paths = make_paths(base)
    drop(base, "online_retail_synthetic", "reversals.csv", _csv([
        "950301,90001,SYNTHETIC RED HEART LANTERN,500,2011-11-04 09:00:00,2.55,90002,United Kingdom",
        "C950302,90001,SYNTHETIC RED HEART LANTERN,-500,2011-11-04 09:40:00,2.55,90002,United Kingdom",   # mirror, 40 min
        "950303,90002,SYNTHETIC WHITE TEA CUP,10,2011-11-04 10:00:00,1.25,90002,United Kingdom",
        "C950304,90002,SYNTHETIC WHITE TEA CUP,-10,2011-11-04 11:01:00,1.25,90002,United Kingdom",       # 61 min: no
        "950305,90003,SYNTHETIC JUMBO BAG SPOTS,10,2011-11-04 12:00:00,1.95,90002,United Kingdom",
        "C950306,90003,SYNTHETIC JUMBO BAG SPOTS,-9,2011-11-04 12:05:00,1.95,90002,United Kingdom",      # quantity differs: no
        "950307,90005,SYNTHETIC CAKE STAND 3 TIER,1,2011-11-04 13:00:00,10.95,90003,France",
        "C950308,90005,SYNTHETIC CAKE STAND 3 TIER,-1,2011-11-04 13:05:00,10.95,90004,Germany",          # other customer: no
    ]))
    assert runner(base).run().status == "succeeded"
    con = duckdb.connect(str(paths.warehouse), read_only=True)
    try:
        flagged = sorted(r[0] for r in con.execute(
            "SELECT invoice_no FROM main_warehouse.fct_sales_lines WHERE is_reversed_order AND invoice_no LIKE '%9503%'"
        ).fetchall())
        rate, rate_excl, reversed_gbp = con.execute(
            "SELECT cancellation_rate, cancellation_rate_excl_reversed, reversed_order_sales_gbp "
            "FROM main_marts.mart_sales_monthly WHERE year_month = '2011-11'").fetchone()
    finally:
        con.close()
    assert flagged == ["950301", "C950302"]
    assert reversed_gbp == Decimal("1275.00") and rate_excl < rate
