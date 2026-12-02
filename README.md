# Retail Analytics Warehouse

A production-inspired, local batch data platform for learning data engineering. The goal: trustworthy sales, cancellation, product and customer reports from messy transaction data.

Built with Python, DuckDB, Parquet, dbt and pytest. The default path needs no cloud, credentials, Docker or network: it runs on a deterministic **synthetic** fixture. The real [UCI Online Retail](https://doi.org/10.24432/C5BW33) dataset (CC BY 4.0) is an optional download (`fetch-uci`). See [docs/sources.md](docs/sources.md) for attribution.

**Status: all 10 milestones are implemented (raw landing; contracts and row identity; partitioned Parquet staging; incremental current layer; dbt foundations; dimensional model; SCD Type 2 customers; marts, reconciliation and report; the runner; operations: drills, runbook, benchmark, lineage, test report, real data).** See [docs/architecture.md](docs/architecture.md) for the full plan.

## Setup

Requires Python 3.11+ (tested on 3.14.6, macOS arm64).

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install --require-hashes -r requirements.lock
.venv/bin/python -m pip install --no-deps -e .
```

Pinned: DuckDB 1.5.5, dbt-core 1.12.7, dbt-duckdb 1.11.1, pytest 9.2.0. `requirements.lock` holds all 64 packages with hashes. Why these versions: [ADR 0001](docs/adr/0001-python-environment-and-lockfile.md), [ADR 0002](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md).

## Quick start: the runner

Drop files in `data/inbox/<source_name>/` and run the whole pipeline with one command:

```bash
mkdir -p data/inbox/online_retail_synthetic data/inbox/customer_changes_synthetic
cp data/fixtures/online_retail_synthetic_v1.csv data/fixtures/online_retail_synthetic_malformed_v1.csv data/inbox/online_retail_synthetic/
cp data/fixtures/customer_changes_synthetic_0*_v1.csv data/inbox/customer_changes_synthetic/
.venv/bin/python -m retail_warehouse run          # exit 0 succeeded, 3 needs attention, 1 failed
.venv/bin/python -m retail_warehouse runs         # recent runs
.venv/bin/python -m retail_warehouse run-status   # stages, timings and metrics of the latest run
```

Copy files into the inbox under a temporary name and rename them to `*.csv` when complete; a file changed in the last 60 seconds is left for the next run (`--settle-seconds`). `run` ingests the inbox, stages, rebuilds the current layer (`--incremental` uses the watermark instead), builds a **candidate** warehouse with dbt, reconciles it, notes past months whose totals changed, checks for breaking schema changes, and only then swaps it in as `data/warehouse/retail.duckdb`. A failed run leaves the last good warehouse in place. Transient errors are retried; everything else fails at once. See [ADR 0013](docs/adr/0013-runner-and-safe-publish.md).

## Commands

```bash
.venv/bin/python -m retail_warehouse generate-fixture       # rewrite both synthetic CSVs (byte-identical every time)
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_malformed_v1.csv
.venv/bin/python -m retail_warehouse manifest               # list every ingestion attempt
.venv/bin/python -m retail_warehouse verify-raw             # re-hash stored files against the manifest
.venv/bin/python -m retail_warehouse stage                  # stage accepted files not yet staged (--all: re-stage everything; --chunk-rows N)
.venv/bin/python -m retail_warehouse inspect-staging        # rows per month and source file, reject reasons
.venv/bin/python -m retail_warehouse refresh-current        # publish the latest version of every invoice (incremental)
.venv/bin/python -m retail_warehouse refresh-current --backfill-from 2010-12 --backfill-to 2011-01
.venv/bin/python -m retail_warehouse refresh-current --full # rebuild every month
.venv/bin/python -m retail_warehouse verify-current         # compare published rows with a full rebuild
.venv/bin/python -m retail_warehouse dbt build              # dbt models + tests → data/warehouse/retail.duckdb
.venv/bin/python -m retail_warehouse dbt test --select stg_sales_lines   # any dbt arguments pass through
.venv/bin/python -m retail_warehouse reconcile              # raw → staging → current → fact → marts, every difference explained
.venv/bin/python -m retail_warehouse report                 # reports/retail_report.md
.venv/bin/python -m pytest                                  # all offline tests
```

`ingest` exit codes: `0` accepted or repeated (safe no-op), `2` stored but rejected (schema or encoding), `1` nothing recorded (missing file, unknown source).

`stage` validates every record against [`contracts/sales_line_staging.v1.json`](contracts/sales_line_staging.v1.json): typed values, exact `Decimal` money, UK local time plus UTC, 13 reject reasons and 13 quality flags. Each row gets a `source_row_id` (file hash + record number) and a `line_key` (invoice | stock code | occurrence).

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

### Incremental loads (Milestone 4)

`refresh-current` publishes `data/current/sales_lines/`: one version of every invoice, from the newest file that mentions it. Runs are incremental: a **watermark** (latest invoice date published) minus a 7-day **lookback** decides which months are rebuilt. Changes that land in older months are recorded as **pending backfill** (exit code `3`) until a bounded `--backfill-from/--backfill-to` run fixes them. A correction with a rejected line doesn't replace the last valid version; it's listed as an **unresolved correction** (also exit `3`) until a valid version arrives. `verify-current` checks the result row by row against a full rebuild. See [ADR 0008](docs/adr/0008-incremental-current-layer.md).

Try it with the two delivery files:

```bash
.venv/bin/python -m retail_warehouse refresh-current     # first run: full
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_delivery_01_v1.csv
.venv/bin/python -m retail_warehouse stage && .venv/bin/python -m retail_warehouse refresh-current
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_delivery_02_v1.csv
.venv/bin/python -m retail_warehouse stage && .venv/bin/python -m retail_warehouse refresh-current   # exit 3: backfill pending
.venv/bin/python -m retail_warehouse verify-current      # shows the 2 months that differ
```

### dbt (Milestone 5)

The `dbt/` project reads the current layer and the rejected lines straight from Parquet and builds two staging views, `stg_sales_lines` and `stg_rejected_lines`, in `data/warehouse/retail.duckdb`. Both have enforced contracts. `dbt build` runs 28 data tests and 1 unit test; one test is a deliberate warning (30 sales without a customer). Always run dbt through `python -m retail_warehouse dbt …`, which sets the data paths. See [ADR 0009](docs/adr/0009-dbt-foundations.md).

### Dimensional model (Milestone 6)

`dbt build` also builds a star schema in `main_warehouse`: `dim_date`, `dim_product` and `fct_sales_lines`. Each fact line has one `line_category` (product sale, service charge, cancellation, adjustment, stock adjustment) and five measures that add up to `line_amount`. See [ADR 0010](docs/adr/0010-dimensional-model.md).

### Customers with history (Milestone 7)

A second synthetic source, a customer change feed, drives `dim_customer`: one row per version of a customer's country and segment, valid over a UTC interval (SCD Type 2). Before a customer's first record, a "not yet known" version keeps their identity without inventing attributes. Each fact line's `customer_key` is the version valid at the moment of the sale. Ingest the feed before `dbt build` (dbt reads it from the raw layer):

```bash
.venv/bin/python -m retail_warehouse ingest --source-name customer_changes_synthetic data/fixtures/customer_changes_synthetic_01_v1.csv
.venv/bin/python -m retail_warehouse ingest --source-name customer_changes_synthetic data/fixtures/customer_changes_synthetic_02_v1.csv
.venv/bin/python -m retail_warehouse dbt build
```

```sql
SET TimeZone = 'UTC';  -- TIMESTAMPTZ values display in the session's time zone
SELECT c.segment, sum(f.line_amount) AS net_amount       -- segment at the time of sale ("as was")
FROM main_warehouse.fct_sales_lines f JOIN main_warehouse.dim_customer c USING (customer_key)
GROUP BY ALL;
```

See [ADR 0011](docs/adr/0011-scd2-customers.md).

### Marts, reconciliation and report (Milestone 8)

Four marts in `main_marts` answer the recurring questions: `mart_sales_daily`, `mart_sales_monthly`, `mart_product_monthly`, `mart_customer_summary`. **Net sales** = product sales + service charges (net of refunds) + manual adjustments + discounts + product cancellations, defined once in `dbt/macros/money.sql`; bad debt, fees, gift vouchers and unclassified codes are outside it. Each line's category is its document type (invoice prefix) × its line type (stock code, from the reviewed reference [`dbt/seeds/stock_code_reference.csv`](dbt/seeds/stock_code_reference.csv); [ADR 0015](docs/adr/0015-line-types-and-full-rebuild.md)). `reconcile` follows every record from raw files to the marts and names each difference (rejected, superseded, withheld), and catches a warehouse that wasn't rebuilt. `report` writes `reports/retail_report.md`. Example queries live in [`sql/`](sql/). See [ADR 0012](docs/adr/0012-marts-reconciliation-report.md).

Full run, from an empty `data/` folder:

```bash
rw() { .venv/bin/python -m retail_warehouse "$@"; }   # a function works in zsh and bash; "$P" wouldn't in zsh
for f in online_retail_synthetic_v1 online_retail_synthetic_malformed_v1 online_retail_synthetic_delivery_01_v1 online_retail_synthetic_delivery_02_v1; do
  rw ingest --source-name online_retail_synthetic data/fixtures/$f.csv; done
for n in 01 02; do rw ingest --source-name customer_changes_synthetic data/fixtures/customer_changes_synthetic_${n}_v1.csv; done
rw stage && rw refresh-current && rw dbt build && rw reconcile && rw report
```

```sql
SELECT d.year_month, sum(f.product_sales_amount) AS product_sales, sum(f.cancellation_amount) AS cancellations
FROM main_warehouse.fct_sales_lines f JOIN main_warehouse.dim_date d USING (date_key)
GROUP BY ALL ORDER BY 1;
```

### Operations (Milestone 10)

```bash
.venv/bin/python -m retail_warehouse drill                  # 8 incidents in a sandbox: detected? recovered? (~80 s)
.venv/bin/python -m retail_warehouse rollback               # put the previous published build back
.venv/bin/python -m retail_warehouse manifest --ids         # ingestion IDs (and retractions)
.venv/bin/python -m retail_warehouse retract ING_ID --reason "sent by mistake"   # take a file out; raw bytes kept
.venv/bin/python -m retail_warehouse benchmark              # incremental vs full refresh at 10k/100k/500k rows
.venv/bin/python -m retail_warehouse lineage --out docs/lineage.md
.venv/bin/python -m pytest --junitxml=reports/pytest.xml && .venv/bin/python -m retail_warehouse test-report --out docs/test_report.md
```

When a run alerts, start with the [runbook](docs/runbook.md). Results: [drills](docs/drill_results.md), [benchmark](docs/benchmark.md), [lineage](docs/lineage.md), [test report](docs/test_report.md). See [ADR 0014](docs/adr/0014-operations-drills-benchmark-lineage.md).

**Real data (optional, needs network once).** Real rows go in their own data folder, never mixed with the synthetic ones:

```bash
.venv/bin/python -m retail_warehouse fetch-uci             # first 50,000 rows → data/uci/inbox/uci_online_retail/
# the whole dataset (541,909 rows, ~30 s to run): --rows 1000000, and its own folders, e.g. data/uci/full/
# staging works in chunks of 50,000 rows, so memory stays bounded (ADR 0017)
.venv/bin/python -m retail_warehouse --raw-root data/uci/raw --staging-root data/uci/staging \
  --current-root data/uci/current --warehouse-path data/uci/warehouse/retail.duckdb --runs-root data/uci/runs \
  run --inbox data/uci/inbox --report-out reports/uci_report.md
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

Two **delivery** files simulate later arrivals for Milestone 4:

| File | Rows | Scenarios |
|---|---|---|
| `online_retail_synthetic_delivery_01_v1.csv` | 4 | new sales on 1–2 Nov 2011; a late sale from 28 Oct (inside the lookback) |
| `online_retail_synthetic_delivery_02_v1.csv` | 5 | invoice 900001 re-sent (one line changed, one removed); 900602 corrected inside the window; a new sale; a sale from 15 Jan 2011 (far outside the window) |

## Docs

- [Architecture and plan](docs/architecture.md)
- [Glossary](docs/glossary.md)
- [Learning journal](docs/learning_journal.md)
- Operations: [runbook](docs/runbook.md), [drill results](docs/drill_results.md), [benchmark](docs/benchmark.md), [lineage](docs/lineage.md), [test report](docs/test_report.md)
- Architecture decision records: [0001 environment](docs/adr/0001-python-environment-and-lockfile.md), [0002 dbt and DuckDB versions](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md), [0003 raw layer](docs/adr/0003-content-addressed-raw-layer.md), [0004 timestamps](docs/adr/0004-timestamps-uk-local-time.md), [0005 row identity](docs/adr/0005-row-identity.md), [0006 money](docs/adr/0006-money-as-decimal.md), [0007 Parquet staging](docs/adr/0007-partitioned-parquet-staging.md), [0008 incremental current layer](docs/adr/0008-incremental-current-layer.md), [0009 dbt foundations](docs/adr/0009-dbt-foundations.md), [0010 dimensional model](docs/adr/0010-dimensional-model.md), [0011 SCD2 customers](docs/adr/0011-scd2-customers.md), [0012 marts, reconciliation, report](docs/adr/0012-marts-reconciliation-report.md), [0013 runner and safe publish](docs/adr/0013-runner-and-safe-publish.md), [0014 operations](docs/adr/0014-operations-drills-benchmark-lineage.md), [0015 line types and full rebuild](docs/adr/0015-line-types-and-full-rebuild.md), [0016 full UCI run](docs/adr/0016-full-uci-run-manual-lines-reversed-orders.md), [0017 chunked staging](docs/adr/0017-chunked-staging.md), [0018 retracting an ingestion](docs/adr/0018-retracting-an-ingestion.md)
- [Data sources and attribution](docs/sources.md)
- Contracts: [`contracts/online_retail_raw.v1.json`](contracts/online_retail_raw.v1.json), [`contracts/sales_line_staging.v1.json`](contracts/sales_line_staging.v1.json), [`contracts/customer_changes_raw.v1.json`](contracts/customer_changes_raw.v1.json), [`contracts/sources.json`](contracts/sources.json)
