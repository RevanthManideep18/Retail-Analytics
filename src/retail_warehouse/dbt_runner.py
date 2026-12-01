"""Run the dbt project (dbt/) in-process, offline, with absolute paths.

dbt reads its inputs from environment variables set here:

    RW_RAW_ROOT        data/raw      (sources: raw.manifest, raw.customer_changes)
    RW_CURRENT_ROOT    data/current  (source: current.sales_lines)
    RW_STAGING_ROOT    data/staging  (source: staging.rejected_lines)
    RW_WAREHOUSE_PATH  data/warehouse/retail.duckdb  (where models are built)

Passing them explicitly (instead of relative paths in YAML) means dbt works
the same from any working directory, and tests can point it at temp folders.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"


def dbt_environment(
    current_root: Path, staging_root: Path, warehouse_path: Path, raw_root: Path
) -> dict[str, str]:
    return {
        "RW_RAW_ROOT": str(raw_root.resolve()),
        "RW_CURRENT_ROOT": str(current_root.resolve()),
        "RW_STAGING_ROOT": str(staging_root.resolve()),
        "RW_WAREHOUSE_PATH": str(warehouse_path.resolve()),
        "DO_NOT_TRACK": "1",  # no anonymous usage statistics (also off in dbt_project.yml)
    }


def run_dbt(
    args: Sequence[str],
    *,
    current_root: Path,
    staging_root: Path,
    warehouse_path: Path,
    raw_root: Path,
    target_path: Path | None = None,
    project_dir: Path | None = None,
):
    """Invoke dbt with ``args`` (for example ``["build"]``) and return dbt's result object."""
    from dbt.cli.main import dbtRunner  # imported lazily: dbt is slow to import

    # RW_DBT_PROJECT_DIR lets a test point a subprocess at a modified copy.
    project_dir = project_dir or Path(os.environ.get("RW_DBT_PROJECT_DIR", DBT_PROJECT_DIR))

    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    env = dbt_environment(current_root, staging_root, warehouse_path, raw_root)
    previous = {key: os.environ.get(key) for key in env}
    os.environ.update(env)
    try:
        full_args = [
            *args,
            "--project-dir", str(project_dir),
            "--profiles-dir", str(project_dir),
        ]
        if target_path is not None:
            full_args += ["--target-path", str(target_path)]
        return dbtRunner().invoke(full_args)
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
