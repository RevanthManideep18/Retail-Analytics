"""Shared test pipeline: run Milestones 1-7 into temp folders, and run dbt there."""

from pathlib import Path

import duckdb

from retail_warehouse import fixtures
from retail_warehouse.current import refresh_current
from retail_warehouse.dbt_runner import DBT_PROJECT_DIR, run_dbt
from retail_warehouse.ingest import ingest_file
from retail_warehouse.stage import StagingContract, stage_ingestion
from retail_warehouse.staging_store import write_staging

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
CONTRACT_PATH = CONTRACTS / "sales_line_staging.v1.json"


def land_sales(base: Path, path: Path) -> dict:
    record = ingest_file(path, "online_retail_synthetic", base / "raw", CONTRACTS)
    write_staging(
        stage_ingestion(base / "raw", record["ingestion_id"], StagingContract.load(CONTRACT_PATH)),
        base / "staging", CONTRACT_PATH,
    )
    return record


def build_pipeline(base: Path) -> Path:
    """All sales files staged and refreshed, plus the customer change feed."""
    for path in [
        fixtures.write_fixture(base / "in" / "main.csv"),
        fixtures.write_malformed_fixture(base / "in" / "bad.csv"),
        fixtures.write_delivery("01", base / "in" / "d1.csv"),
        fixtures.write_delivery("02", base / "in" / "d2.csv"),
    ]:
        land_sales(base, path)
    refresh_current(base / "staging", base / "current", base / "raw")
    for name in fixtures.CUSTOMER_CHANGES:
        path = fixtures.write_customer_changes(name, base / "in" / fixtures.customer_changes_filename(name))
        assert ingest_file(path, "customer_changes_synthetic", base / "raw", CONTRACTS)["status"] == "accepted"
    return base


def warehouse_path(base: Path, current: Path | None = None) -> Path:
    return base / "warehouse" / f"{(current or base).name}.duckdb"


def dbt(base: Path, args, current: Path | None = None, project_dir: Path = DBT_PROJECT_DIR):
    return run_dbt(
        args,
        current_root=current or base / "current",
        staging_root=base / "staging",
        warehouse_path=warehouse_path(base, current),
        raw_root=base / "raw",
        target_path=base / "target" / (current or base).name,
        project_dir=project_dir,
    )


def statuses(result) -> dict[str, str]:
    return {r.node.name: str(r.status) for r in result.result.results}


def warehouse(base: Path):
    # Plain connect: dbt-duckdb keeps its own connection open in this process,
    # and DuckDB refuses a second one with different settings (read_only).
    return duckdb.connect(str(warehouse_path(base)))
