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
    """Run the whole Milestone 1-4 pipeline once into temp folders."""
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
    return base


def dbt(base: Path, args, current: Path | None = None, project_dir: Path = DBT_PROJECT_DIR):
    return run_dbt(
        args,
        current_root=current or base / "current",
        staging_root=base / "staging",
        warehouse_path=base / "warehouse" / f"{(current or base).name}.duckdb",
        target_path=base / "target" / (current or base).name,
        project_dir=project_dir,
    )


def statuses(result) -> dict[str, str]:
    return {r.node.name: str(r.status) for r in result.result.results}


def test_build_passes_on_pipeline_output_with_one_expected_warning(built):
    result = dbt(built, ["build"])
    assert result.success
    status = statuses(result)
    assert status["stg_sales_lines"] == "success"
    assert status["stg_sales_lines_derives_month_and_flags"] == "pass"  # unit test
    assert status["not_null_stg_sales_lines_customer_id"] == "warn"  # missing customers are expected
    assert {s for name, s in status.items() if name != "not_null_stg_sales_lines_customer_id"} <= {"success", "pass"}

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
