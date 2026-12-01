# ADR 0009: dbt foundations: Parquet sources, thin staging views, contracts and layered tests

- **Status:** accepted
- **Date:** 2026-12-01

## Context

From here on, transformations (dimensions, facts, marts) are SQL. dbt gives us a dependency graph (`ref`, `source`), tests that run against real data, and contracts on column names and types. It must work offline, from any working directory, and from pytest with temp folders.

## Decision

**Project layout:** `dbt/` holds `dbt_project.yml`, `profiles.yml`, `models/`, `tests/`. The warehouse is a DuckDB file at `data/warehouse/retail.duckdb` (gitignored). Staging models build into schema `main_staging`.

**Paths through environment variables.** `python -m retail_warehouse dbt build` (module `dbt_runner.py`) sets `RW_CURRENT_ROOT`, `RW_STAGING_ROOT` and `RW_WAREHOUSE_PATH` to absolute paths and runs dbt in-process with `dbtRunner`. YAML reads them with `env_var()`. No relative paths, so dbt behaves the same wherever it's launched. `DO_NOT_TRACK=1` and `send_anonymous_usage_stats: false` keep it offline.

**Sources read Parquet directly** via dbt-duckdb's `external_location`; nothing is copied into the database:

| Source | Reads | Why |
|---|---|---|
| `current.sales_lines` | `data/current/sales_lines/invoice_month=*/data.parquet` | the latest valid version of every invoice (ADR 0008) |
| `staging.rejected_lines` | `data/staging/rejected_lines/*.parquet` | to inspect and later report rejects |

`hive_types_autocast = false` keeps the folder value `invoice_month` as text. Using `hive_types = {...}` isn't possible here, because dbt-duckdb formats `external_location` with Python's `str.format` and the braces would break it.

**Staging models are thin views** (`stg_sales_lines`, `stg_rejected_lines`): select, rename, light derivations (`invoice_month` from the business date, `is_cancellation`, `is_product`, `has_customer`, raw text pulled out of the rejects' JSON). No business rules yet: what counts as revenue belongs in the marts (Milestones 6 and 8).

**Contracts are enforced** (`contract: enforced: true`) on both models: dbt fails the build if a column's name or type changes. A pytest test checks that `stg_sales_lines`' dbt types equal the types in `contracts/sales_line_staging.v1.json`, so the two contracts can't drift apart.

**Tests in layers**

| Kind | Example | Catches |
|---|---|---|
| built-in generic | `unique`, `not_null`, `accepted_values` | duplicates, missing values, unknown codes |
| our own generic | `expression_is_true` (fails when the expression is false **or NULL**) | row rules: amount = quantity × price; month matches folder |
| singular | `assert_one_version_per_invoice`, `assert_published_versions_have_no_rejected_lines` | Milestone 4 rules checked independently from dbt |
| unit test | `stg_sales_lines_derives_month_and_flags` | the model's logic on hand-written rows, without real data |
| severity `warn` | `not_null` on `customer_id` | expected conditions worth seeing (30 rows) without failing the build |

The unit test's input is typed SQL (`format: sql`): dbt builds mock inputs by looking up the source's columns in the database, and an `external_location` source has no table to look up.

## Consequences

- Measured 2026-12-01: `dbt build` = 2 views, 28 data tests, 1 unit test; dbt's own work 0.6 s, 3.8 s wall-clock including startup, peak ≈ 200 MiB. The warehouse file holds only views (268 KB).
- **Limit of data tests:** with a backfill pending (Milestone 4), all 31 checks still passed while `verify-current` showed December off by £11.70. Tests check rules *within* the data; missing or stale data needs comparison with an independent reference. That's reconciliation, Milestone 8.
- `unique` on `source_row_id` can't catch an invoice published twice (each copy has its own ID); `unique` on the business key `line_key` can. Tests need the right key.
- In-process dbt keeps its DuckDB connection open, so a second connection in the same Python process must use the same settings (no `read_only=True`).
- Views mean every query re-reads Parquet. Fine at this scale; Milestone 6 decides which models become tables.
