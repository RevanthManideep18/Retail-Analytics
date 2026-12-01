"""dbt foundations: the project builds, contracts and tests catch real breakage,
and dbt's contract agrees with the JSON staging contract."""

import json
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
