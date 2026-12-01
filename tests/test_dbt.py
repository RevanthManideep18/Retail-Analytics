"""dbt foundations: the project builds, contracts and tests catch real breakage,
and dbt's contract agrees with the JSON staging contract."""

import json
from decimal import Decimal
import shutil
from pathlib import Path

import duckdb
import pytest
import yaml

from retail_warehouse import fixtures
from retail_warehouse.current import refresh_current
from retail_warehouse.dbt_runner import DBT_PROJECT_DIR, run_dbt
from retail_warehouse.ingest import ingest_file
from retail_warehouse.stage import StagingContract, stage_ingestion
from retail_warehouse.staging_store import write_staging

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
CONTRACT_PATH = CONTRACTS / "sales_line_staging.v1.json"
STAGING_YML = DBT_PROJECT_DIR / "models" / "staging" / "_staging.yml"


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    """Run the whole Milestone 1-4 pipeline once into temp folders, plus the
    Milestone 7 customer change feed (read by dbt, not by Python staging)."""
    base = tmp_path_factory.mktemp("pipeline")
    raw, staging, current = base / "raw", base / "staging", base / "current"
    contract = StagingContract.load(CONTRACT_PATH)
    inputs = [
        fixtures.write_fixture(base / "in" / "main.csv"),
        fixtures.write_malformed_fixture(base / "in" / "bad.csv"),
        fixtures.write_delivery("01", base / "in" / "d1.csv"),
        fixtures.write_delivery("02", base / "in" / "d2.csv"),
    ]
    for path in inputs:
        record = ingest_file(path, "online_retail_synthetic", raw, CONTRACTS)
        write_staging(stage_ingestion(raw, record["ingestion_id"], contract), staging, CONTRACT_PATH)
    refresh_current(staging, current, raw)
    for name in fixtures.CUSTOMER_CHANGES:
        path = fixtures.write_customer_changes(name, base / "in" / fixtures.customer_changes_filename(name))
        assert ingest_file(path, "customer_changes_synthetic", raw, CONTRACTS)["status"] == "accepted"
    return base


def dbt(base: Path, args, current: Path | None = None, project_dir: Path = DBT_PROJECT_DIR):
    return run_dbt(
        args,
        current_root=current or base / "current",
        staging_root=base / "staging",
        warehouse_path=base / "warehouse" / f"{(current or base).name}.duckdb",
        raw_root=base / "raw",
        target_path=base / "target" / (current or base).name,
        project_dir=project_dir,
    )


def statuses(result) -> dict[str, str]:
    return {r.node.name: str(r.status) for r in result.result.results}


EXPECTED_WARNINGS = {
    "not_null_stg_sales_lines_customer_id",  # 30 sales without a customer
    "stg_customer_changes_rows_are_valid",   # 2 rejected feed rows
    "dim_customer_has_no_inferred_customers",  # 90012 buys but isn't in the feed
    "assert_no_sales_before_the_customer_is_known",  # 90011 buys before its first feed record
}


def test_build_passes_on_pipeline_output_with_only_expected_warnings(built):
    result = dbt(built, ["build"])
    assert result.success
    status = statuses(result)
    assert status["stg_sales_lines"] == "success"
    assert status["stg_sales_lines_derives_month_and_flags"] == "pass"  # unit test
    assert {name for name, s in status.items() if s == "warn"} == EXPECTED_WARNINGS
    assert {s for name, s in status.items() if name not in EXPECTED_WARNINGS} <= {"success", "pass"}

    # Plain connect: dbt-duckdb keeps its own connection open in this process,
    # and DuckDB refuses a second one with different settings (read_only).
    con = duckdb.connect(str(built / "warehouse" / f"{built.name}.duckdb"))
    try:
        rows, amount = con.execute(
            "SELECT count(*), sum(line_amount) FROM main_staging.stg_sales_lines"
        ).fetchone()
    finally:
        con.close()
    assert rows == 182  # same as the current layer after both deliveries + full refresh


def test_data_tests_catch_an_invoice_published_twice(built, tmp_path):
    # Build a broken current layer: December plus a second copy of invoice
    # 900002 that claims to come from another file.
    broken = tmp_path / "broken_current"
    for month_dir in (built / "current" / "sales_lines").iterdir():
        target = broken / "sales_lines" / month_dir.name
        target.mkdir(parents=True)
        shutil.copy(month_dir / "data.parquet", target / "data.parquet")
    december = broken / "sales_lines" / "invoice_month=2010-12" / "data.parquet"
    con = duckdb.connect()
    con.execute(
        f"COPY (SELECT * FROM read_parquet('{december}') UNION ALL "
        f"SELECT * REPLACE ('ffff' || source_row_id AS source_row_id, 'ffff' AS source_file_sha256) "
        f"FROM read_parquet('{december}') WHERE invoice_no = '900002') "
        f"TO '{tmp_path / 'dec.parquet'}' (FORMAT parquet)"
    )
    con.close()
    shutil.move(tmp_path / "dec.parquet", december)

    result = dbt(built, ["build"], current=broken)
    assert not result.success
    status = statuses(result)
    assert status["assert_one_version_per_invoice"] == "fail"
    assert status["unique_stg_sales_lines_line_key"] == "fail"
    assert status["unique_stg_sales_lines_source_row_id"] == "pass"  # IDs differ, so only the business key catches it


def test_contract_stops_a_type_change(built, tmp_path):
    project = tmp_path / "dbt_project"
    shutil.copytree(DBT_PROJECT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
    model = project / "models" / "staging" / "stg_sales_lines.sql"
    text = model.read_text()
    model.write_text(text.replace("    quantity,\n", "    quantity::bigint as quantity,\n", 1))

    result = dbt(built, ["build", "--select", "stg_sales_lines"], project_dir=project)
    assert not result.success
    assert statuses(result)["stg_sales_lines"] == "error"


def test_dbt_contract_matches_the_json_staging_contract():
    json_types = {
        c["name"]: c["type"].removesuffix(" NULL").lower()
        for c in json.loads(CONTRACT_PATH.read_text())["columns"]
    }
    models = {m["name"]: m for m in yaml.safe_load(STAGING_YML.read_text())["models"]}
    dbt_types = {c["name"]: c["data_type"].lower() for c in models["stg_sales_lines"]["columns"]}
    aliases = {"timestamptz": "timestamp with time zone"}
    for name, json_type in json_types.items():
        assert name in dbt_types, f"{name} is in the JSON contract but not in dbt"
        assert dbt_types[name] == aliases.get(json_type, json_type), name


def warehouse(built: Path):
    # Plain connect (see test_build_passes_on_pipeline_output...): same settings as dbt's connection.
    return duckdb.connect(str(built / "warehouse" / f"{built.name}.duckdb"))


def test_fact_splits_money_by_line_category(built):
    assert dbt(built, ["build"]).success
    con = warehouse(built)
    try:
        by_category = {
            category: (lines, amount)
            for category, lines, amount in con.execute(
                "SELECT line_category, count(*), sum(line_amount) FROM main_warehouse.fct_sales_lines GROUP BY 1"
            ).fetchall()
        }
        measures = con.execute(
            "SELECT sum(product_sales_amount), sum(service_charge_amount), sum(cancellation_amount), "
            "sum(adjustment_amount), sum(stock_adjustment_amount), sum(line_amount) FROM main_warehouse.fct_sales_lines"
        ).fetchone()
    finally:
        con.close()
    assert by_category == {
        "product_sale": (176, Decimal("75531.865")),
        "service_charge": (2, Decimal("5053.990")),      # postage + manual
        "cancellation": (2, Decimal("-68010.950")),
        "adjustment": (1, Decimal("-1500.000")),         # bad debt
        "stock_adjustment": (1, Decimal("0.000")),       # 'damaged', zero price
    }
    assert sum(measures[:5]) == measures[5]


def test_dim_date_is_a_full_calendar_and_dim_product_picks_sales_descriptions(built):
    assert dbt(built, ["build"]).success
    con = warehouse(built)
    try:
        days, first, last = con.execute(
            "SELECT count(*), min(calendar_date), max(calendar_date) FROM main_warehouse.dim_date"
        ).fetchone()
        products = dict(con.execute("SELECT stock_code, description FROM main_warehouse.dim_product").fetchall())
    finally:
        con.close()
    assert (days, str(first), str(last)) == (365, "2010-12-01", "2011-11-30")  # whole months
    assert products["90007"] == "SYNTHETIC GLASS STAR CANDLE"  # not the 'damaged' note
    assert products["90001"] == "SYNTHETIC RED HEART LANTERN"  # the blank one is ignored
    assert "90004A" in products and "90004a" not in products


def test_reconciliation_catches_a_join_fan_out(built, tmp_path):
    # Break dim_product: one row per (stock code, description) instead of per
    # stock code. 90007 now has two rows, so its fact lines get duplicated.
    project = tmp_path / "dbt_project"
    shutil.copytree(DBT_PROJECT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
    model = project / "models" / "warehouse" / "dim_product.sql"
    text = model.read_text()
    good = ("        arg_max(description, (sale_uses, all_uses, last_used)) as description,\n"
            "        count(*) as description_variants\n    from description_counts\n    group by stock_code\n")
    bad = ("        description,\n"
           "        count(*) as description_variants\n    from description_counts\n    group by stock_code, description\n")
    assert good in text
    model.write_text(text.replace(good, bad))

    # Skip unit tests: the dim_product unit test would fail first and skip everything downstream.
    build = dbt(built, ["build", "--exclude", "test_type:unit"], project_dir=project)
    assert not build.success
    status = statuses(build)
    assert status["unique_dim_product_stock_code"] == "fail"
    assert status["fct_sales_lines"] == "skipped"  # `build` stops bad data spreading downstream

    # `run` then `test` has no such guard: the fact is built from the broken
    # dimension first, and only the tests afterwards notice.
    assert dbt(built, ["run"], project_dir=project).success
    test = dbt(built, ["test", "--exclude", "test_type:unit"], project_dir=project)
    assert not test.success
    status = statuses(test)
    assert status["assert_fct_sales_lines_reconciles_with_staging"] == "fail"
    assert status["unique_fct_sales_lines_sales_line_key"] == "fail"
    # Every key still resolves, so a relationships test alone wouldn't notice.
    assert status["relationships_fct_sales_lines_product_key__product_key__ref_dim_product_"] == "pass"


def test_dim_customer_builds_history_from_the_feed(built):
    assert dbt(built, ["build"]).success
    con = warehouse(built)
    try:
        con.execute("SET TimeZone = 'UTC'")
        versions = con.execute(
            "SELECT customer_id, list((country, segment, strftime(valid_from, '%Y-%m-%d %H:%M')) ORDER BY valid_from) "
            "FROM main_warehouse.dim_customer WHERE customer_id IS NOT NULL AND NOT is_not_yet_known GROUP BY 1"
        ).fetchall()
        sale_versions = dict(con.execute(
            "SELECT f.invoice_no, c.country || '/' || c.segment FROM main_warehouse.fct_sales_lines f "
            "JOIN main_warehouse.dim_customer c USING (customer_key) "
            "WHERE f.invoice_no IN ('900001', '900108', '900005') GROUP BY ALL"
        ).fetchall())
        early = con.execute(
            "SELECT DISTINCT c.customer_id, c.segment, c.valid_to::date::varchar FROM main_warehouse.fct_sales_lines f "
            "JOIN main_warehouse.dim_customer c USING (customer_key) WHERE c.is_not_yet_known"
        ).fetchall()
        lines, unknown = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE customer_key = 'unknown') FROM main_warehouse.fct_sales_lines"
        ).fetchone()
    finally:
        con.close()
    history = {customer: [v[0] for v in vs] for customer, vs in versions}
    assert history["90001"] == ["United Kingdom", "France"]           # moved on Dec 20
    assert history["90006"] == ["France", "Netherlands", "Belgium"]   # late event slotted in between
    assert history["90003"] == ["France"]                             # no-op change ignored
    assert history["90005"] == ["United Kingdom"]                     # duplicate row counted once
    assert history["90007"] == ["EIRE"]                               # file 02 corrected the change away
    assert history["90012"] == [None]                                 # inferred: buys, never in the feed
    assert "90008" in history and len(history["90008"]) == 1          # its naive-time change was rejected
    assert dict(versions)["90011"][0][2] == "2011-01-01 00:00"        # starts at its record, not before
    # Point-in-time join: 900001 (Dec 1) was bought as a UK customer, 900108 (Dec 22) as French.
    assert sale_versions["900001"] == "United Kingdom/retail"
    assert sale_versions["900108"] == "France/retail"
    # 90011's December sales keep the customer but not invented attributes.
    assert early == [("90011", "unknown", "2011-01-01")]
    assert (lines, unknown) == (182, 30)  # no line lost or duplicated by the history join


def test_overlapping_customer_versions_are_caught(built, tmp_path):
    # Break dim_customer: each version ends 7 days AFTER the next one starts.
    # 90001's sales on Dec 22 and Dec 25 now match both the UK and the France version.
    project = tmp_path / "dbt_project"
    shutil.copytree(DBT_PROJECT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
    model = project / "models" / "warehouse" / "dim_customer.sql"
    good = "coalesce(lead(effective_at_utc) over w, "
    text = model.read_text()
    assert good in text
    model.write_text(text.replace(good, "coalesce(lead(effective_at_utc) over w + interval 7 day, "))

    assert dbt(built, ["run"], project_dir=project).success
    test = dbt(built, ["test", "--exclude", "test_type:unit"], project_dir=project)
    assert not test.success
    status = statuses(test)
    assert status["assert_customer_versions_have_no_overlaps_or_gaps"] == "fail"
    assert status["assert_fct_sales_lines_reconciles_with_staging"] == "fail"  # fan-out
    assert status["unique_fct_sales_lines_sales_line_key"] == "fail"
    assert status["unique_dim_customer_customer_key"] == "pass"  # the dimension's own key looks fine


def test_python_staging_leaves_the_customer_feed_to_dbt(built):
    from retail_warehouse.ingest import Manifest
    from retail_warehouse.stage import StagingError, accepted_ingestions

    records = Manifest(built / "raw" / "manifest.jsonl").records()
    feed = [r["ingestion_id"] for r in records if r["contract"] == "customer_changes_raw"]
    assert len(feed) == 2
    assert not set(feed) & set(accepted_ingestions(built / "raw"))
    with pytest.raises(StagingError, match="not sales"):
        stage_ingestion(built / "raw", feed[0], StagingContract.load(CONTRACT_PATH))
