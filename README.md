# Retail Analytics Warehouse

A production-inspired, local batch data platform for learning data engineering. The goal: trustworthy sales, cancellation, product and customer reports from messy transaction data.

Built with Python, DuckDB, Parquet, dbt and pytest. The default path needs no cloud, credentials, Docker or network: it runs on a deterministic **synthetic** fixture. The real [UCI Online Retail](https://doi.org/10.24432/C5BW33) dataset (CC BY 4.0) will be an optional download in a later milestone. See [docs/sources.md](docs/sources.md) for attribution.

**Status: Milestones 1–3 of 10 are implemented (raw landing; contracts and row identity; partitioned Parquet staging).** See [docs/architecture.md](docs/architecture.md) for the full plan.

## Setup

Requires Python 3.11+ (tested on 3.14.6, macOS arm64).

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install --require-hashes -r requirements.lock
.venv/bin/python -m pip install --no-deps -e .
```

Pinned: DuckDB 1.5.5, dbt-core 1.12.7, dbt-duckdb 1.11.1, pytest 9.2.0. `requirements.lock` holds all 64 packages with hashes. Why these versions: [ADR 0001](docs/adr/0001-python-environment-and-lockfile.md), [ADR 0002](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md).

## Commands

```bash
.venv/bin/python -m retail_warehouse generate-fixture       # rewrite both synthetic CSVs (byte-identical every time)
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_malformed_v1.csv
.venv/bin/python -m retail_warehouse manifest               # list every ingestion attempt
.venv/bin/python -m retail_warehouse verify-raw             # re-hash stored files against the manifest
.venv/bin/python -m retail_warehouse stage                  # validate accepted files → partitioned Parquet in data/staging/
.venv/bin/python -m retail_warehouse inspect-staging        # rows per month and source file, reject reasons
.venv/bin/python -m pytest                                  # 60 offline tests
```

`ingest` exit codes: `0` accepted or repeated (safe no-op), `2` stored but rejected (schema or encoding), `1` nothing recorded (missing file, unknown source).

`stage` validates every record against [`contracts/sales_line_staging.v1.json`](contracts/sales_line_staging.v1.json): typed values, exact `Decimal` money, UK local time plus UTC, 12 reject reasons and 13 quality flags. Each row gets a `source_row_id` (file hash + record number) and a `line_key` (invoice | stock code | occurrence).

Staged rows are written as Parquet, one file per UK business month per source file:

```
data/staging/sales_lines/invoice_month=2010-12/part-<file sha256[:16]>.parquet
data/staging/rejected_lines/part-<file sha256[:16]>.parquet
data/staging/staging_log.jsonl        # counts, partitions, files, seconds, peak memory per run
```

Re-staging a file replaces only its own parts and produces byte-identical Parquet. Query it directly:

```sql
SELECT invoice_month, invoice_type, count(*), sum(line_amount)
FROM read_parquet('data/staging/sales_lines/invoice_month=*/*.parquet', hive_partitioning = true)
GROUP BY ALL ORDER BY ALL;
```

## The synthetic fixture

`data/fixtures/online_retail_synthetic_v1.csv`: 176 rows, 78 invoices. **Every value is invented**: invoice numbers 900001+, customer IDs 90001+, and "SYNTHETIC" in every description. It contains 17 deliberate scenarios plus seeded ordinary sales:

| Case | What it exercises |
|---|---|
| S01 | normal multi-line sale |
| S02 | genuine repeated line (identical line twice on one invoice) |
| S03 | invoice + stock code not unique (same product, different quantity) |
| S04 | cancellation (`C` prefix, negative quantity) |
| S05 | negative quantity without `C`, no customer, zero price |
| S06 | sale with missing customer |
| S07 | zero price with a customer |
| S08 | negative price (`A` prefix adjustment) |
| S09 | unexpectedly high manual price |
| S10 | non-product line (postage) |
| S11 | missing description |
| S12 | three-decimal price (rounding rules) |
| S13 | 2011-03-27 01:30, which doesn't exist in UK local time |
| S14 | 2011-10-30 01:30, which happens twice in UK local time |
| S15 | formatting noise (`90008.0`, lowercase code, extra spaces) |
| S16 | extreme quantity cancelled minutes later |
| S17 | month and year boundary |

A second synthetic file, `data/fixtures/online_retail_synthetic_malformed_v1.csv` (15 rows), has a valid header but rows that each break a staging rule (bad quantity, `£` in a price, month 13, a C invoice with positive quantity, 9 fields…), so the reject path runs on a real file.

## Docs

- [Architecture and plan](docs/architecture.md)
- [Glossary](docs/glossary.md)
- [Learning journal](docs/learning_journal.md)
- Architecture decision records: [0001 environment](docs/adr/0001-python-environment-and-lockfile.md), [0002 dbt and DuckDB versions](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md), [0003 raw layer](docs/adr/0003-content-addressed-raw-layer.md), [0004 timestamps](docs/adr/0004-timestamps-uk-local-time.md), [0005 row identity](docs/adr/0005-row-identity.md), [0006 money](docs/adr/0006-money-as-decimal.md), [0007 Parquet staging](docs/adr/0007-partitioned-parquet-staging.md)
- [Data sources and attribution](docs/sources.md)
- Contracts: [`contracts/online_retail_raw.v1.json`](contracts/online_retail_raw.v1.json), [`contracts/sales_line_staging.v1.json`](contracts/sales_line_staging.v1.json), [`contracts/sources.json`](contracts/sources.json)
