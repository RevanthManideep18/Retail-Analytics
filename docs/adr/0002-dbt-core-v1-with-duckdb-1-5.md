# ADR 0002: dbt Core 1.12 + dbt-duckdb 1.11.1 + DuckDB 1.5.5

- **Status:** accepted; confirmed by the learner on 2026-11-30 after reviewing the v1 vs v2 trade-off
- **Date:** 2026-11-30

## Context

- dbt prints "dbt v2 is available, and is the default for new installations". v2 is a Rust rewrite. The [upgrade guide](https://docs.getdbt.com/docs/dbt-versions/dbt-upgrade/upgrading-to-v2) lists DuckDB as "CLI only". The default `dbt` distribution has its own "dbt v2 license agreement"; `dbt-oss` is the Apache 2.0 runtime. The guide says dbt v1.x "remains fully supported", but new capabilities will land in v2 only.
- dbt-core 1.12.7 (latest v1) supports Python 3.14. dbt-duckdb 1.11.1 requires `duckdb>=1.0.0` and lists Python 3.14.
- dbt-duckdb 1.11.1's release notes pin DuckDB **1.5.5** for their MotherDuck and Buena Vista tests, and mention DuckDB 2.0 only as "pre-release coverage in nightly CI".

## Decision

Use dbt Core 1.12.7 with dbt-duckdb 1.11.1 and DuckDB 1.5.5:

- Apache 2.0, installable and lockable with pip, and the most documented path for a beginner.
- DuckDB 1.5.5 is the version the adapter's own tests pin, so it's the lowest-risk pairing.
- Anonymous usage statistics are disabled in the dbt project (`send_anonymous_usage_stats: false`).

Verified on 2026-11-30 on this Mac: a throwaway dbt project read a Parquet file, built a model and passed `unique` and `not_null` tests. `2.50 × 3` stayed `Decimal('7.50')` (type `DECIMAL(18,2)`).

## Consequences

- dbt models will avoid deprecated syntax (for example, `--select` not `--models`) and unknown YAML keys, so a later move to v2's stricter parser is cheap.
- **Future extension:** evaluate dbt v2 (`dbt-oss`) once its DuckDB support covers what this project uses.
- Project 1 used DuckDB 2.0.0. That's fine there, but this project deliberately stays on 1.5.x for adapter compatibility.
