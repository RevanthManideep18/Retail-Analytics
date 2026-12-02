# Architecture and plan

## Target architecture

```mermaid
flowchart TD
    GEN["Synthetic generator<br/>(seeded, offline default)"] --> ING
    UCI["UCI Online Retail<br/>(optional, CC BY 4.0, ≤50k rows)"] -.-> ING
    ING["1 · Raw landing<br/>hash · contract match · manifest"] --> RAW[("data/raw/<br/>immutable files + manifest.jsonl")]
    RAW --> STG["2 · Staging (Python)<br/>typed Decimal parsing · stable row IDs<br/>accept / reject with reasons"]
    STG --> PQ[("data/staging/<br/>partitioned Parquet")]
    PQ --> CUR["Current layer<br/>latest version per invoice<br/>watermark · lookback · backfill"]
    CUR --> DBT["3 · Warehouse (dbt on DuckDB)<br/>dim_date · dim_product · dim_customer (SCD2)<br/>fct_sales_lines"]
    CHG["Synthetic customer-change feed"] -.-> DBT
    DBT --> MART["4 · Marts<br/>sales · cancellations · product · customer"]
    MART --> PUB["5 · Publish<br/>candidate DB → checks → atomic swap"]
    PUB --> REP["Report + SQL examples"]
    RUN["Runner: run IDs · stage status · retries · counts · timings"] -.controls.-> ING & STG & DBT & PUB
```

Everything runs locally and **sequentially** (one heavy stage at a time) to stay comfortable on 8 GB of RAM.

## Milestones

| # | Milestone | Status |
|---|---|---|
| 1 | Raw landing: deterministic fixture, content-addressed storage, manifest, repeated-ingestion detection, schema versions | **implemented** |
| 2 | Contracts and row identity: Decimal parsing, stable source-row IDs, accept/reject reasons, timestamp rules | **implemented** |
| 3 | Partitioned Parquet staging, idempotent partition rewrites | **implemented** |
| 4 | Incremental loads: watermark + lookback, corrections, bounded backfill | **implemented** |
| 5 | dbt foundations: sources, staging models, tests, contracts | **implemented** |
| 6 | Dimensional model: date, product, sales-line fact; grain of every table; money and cancellation rules | **implemented** |
| 7 | SCD Type 2 customers from a synthetic change feed; historical joins; overlap tests | **implemented** |
| 8 | Marts, reconciliation, SQL examples, compact report | **implemented** |
| 9 | Runner: run IDs, retries, stage status, CLI, safe publish, metrics, schema-change log | **implemented** |
| 10 | Incident injection and recovery runbook, incremental vs rebuild comparison, optional real data, lineage, test report | **implemented** |

## Implemented now (Milestone 1)

```
generate-fixture ─► data/fixtures/online_retail_synthetic_v1.csv  (committed, deterministic)
ingest ──────────► sha256 ─► match header to contracts/*.v*.json
                    ├─ new bytes        → copy (temp + fsync + rename + hash check, read-only)
                    │                     → data/raw/<source>/sha256-<hash>/<file> + metadata.json
                    ├─ same bytes again → no copy, status duplicate_ingestion
                    └─ every attempt    → one line appended to data/raw/manifest.jsonl
verify-raw ──────► re-hash every stored file against the manifest
```

| Status | Meaning | Staging will |
|---|---|---|
| `accepted` | header matches a contract version | read it |
| `duplicate_ingestion` | same bytes already stored for this source | ignore it (already have it) |
| `rejected_schema` | header matches no contract version; diff recorded | skip it, alert |
| `rejected_unreadable` | bytes not valid in the contract's encoding | skip it, alert |

## Implemented now (Milestone 2)

```
manifest (status = accepted only) → stored raw CSV → for each CSV record:
    source_row_id = <file sha256[:16]>-<record number>      line_key = invoice|stock code|occurrence
    validate against contracts/sales_line_staging.v1.json
      ├─ any reject reason → rejected (original text + every reason)
      └─ otherwise         → accepted (typed: int, Decimal, local + UTC timestamps, flags)
```

## Implemented now (Milestone 3)

```
StagingResult ─► typed JSON Lines (decimals as text) ─► DuckDB read_json(columns from contract)
   ├─ per invoice_month: COPY … ORDER BY source_record_number → temp.parquet → atomic rename
   │     data/staging/sales_lines/invoice_month=YYYY-MM/part-<sha16>.parquet
   ├─ rejects → data/staging/rejected_lines/part-<sha16>.parquet
   ├─ remove this source's parts in months it no longer produces
   └─ append data/staging/staging_log.jsonl (counts, partitions, files, seconds, peak RSS)
```

| Table | Grain | Partitioned by |
|---|---|---|
| `sales_lines` | one accepted record of one raw file | `invoice_month` (UK business month) |
| `rejected_lines` | one rejected record of one raw file | not partitioned (one file per source) |

**Staging grain:** one row per data record of one accepted raw file. Identical records stay separate rows.

| Concern | Rule | Where |
|---|---|---|
| Cancellations | `C` prefix → `invoice_type = cancellation`; quantity must be negative | contract, ADR 0005 |
| Negative quantity without `C` | accepted, flagged `negative_quantity_without_cancellation` | contract |
| Missing customer | accepted, `customer_id` NULL, flagged | contract |
| Unexpected prices | zero → flag; ≥ 1000 → flag; negative → reject unless `A` invoice; > 3 dp or symbols → reject | ADR 0006 |
| Timestamps | UK local assumption; DST gap and overlap resolved with `fold=0` and flagged | ADR 0004 |

## Implemented now (Milestone 4)

```
stage            → skips files already in staging_log.jsonl (--all re-stages everything)
refresh-current  → owner of each invoice = newest file whose lines for it were ALL accepted
                   newer version with a rejected line → keep last valid, list as unresolved correction (exit 3)
   ├─ first run / --full : rebuild every month
   ├─ incremental        : only if new staged files; rebuild months ≥ month(watermark − 7 days)
   │                        changes in older months → pending_backfill (exit 3), not silently dropped
   └─ --backfill-from/to : rebuild a bounded month range, clear its pending entries
   → data/current/sales_lines/invoice_month=YYYY-MM/data.parquet, then _state.json, then refresh_log.jsonl
verify-current   → compare published rows with a full rebuild (EXCEPT ALL, every column)
```

| Table | Grain | Partitioned by |
|---|---|---|
| `current.sales_lines` | one accepted line of the **latest version** of an invoice | `invoice_month` |

| Change in a new file | Inside the window | Outside the window |
|---|---|---|
| new or late rows | published | pending backfill |
| corrected invoice | published, described line by line | pending backfill |
| correction with a rejected line | last valid version kept, unresolved correction | same |

## Implemented now (Milestone 5)

```
python -m retail_warehouse dbt build      (dbt_runner.py: absolute paths via env vars, offline)
  sources (Parquet via external_location, nothing copied)
    current.sales_lines     ← data/current/sales_lines/invoice_month=*/data.parquet
    staging.rejected_lines  ← data/staging/rejected_lines/*.parquet
  models (views, schema main_staging, contracts enforced)
    stg_sales_lines         one line of the latest valid version of an invoice
    stg_rejected_lines      one rejected record, raw text pulled out of JSON
  tests: 28 data tests (built-in, own generic, singular, 1 warn) + 1 unit test
→ data/warehouse/retail.duckdb
```

| What dbt tests catch | What they can't |
|---|---|
| rule breaks inside the data (amount ≠ qty × price, two versions of an invoice, unknown codes, type drift) | data that is missing or stale (a pending backfill passes every test): needs reconciliation, Milestone 8 |

## Implemented now (Milestone 6)

```
stg_sales_lines ─┬─► dim_date         one calendar day (whole months, incl. days without sales)
                 ├─► dim_product      one stock code (description rule, md5 key)
                 └─► fct_sales_lines  one current invoice line ──► date_key, product_key
                                       line_category + 5 measures that add up to line_amount
```

| Table | Grain | Key |
|---|---|---|
| `dim_date` | one calendar date | `date_key` (yyyymmdd) |
| `dim_product` | one stock code | `product_key` = md5(stock_code)[:16] |
| `fct_sales_lines` | one line of the latest valid version of an invoice | `sales_line_key` (= `line_key`) |

Money: exact DECIMAL(18,3) in the fact; cancellations negative on their own date; totals rounded to pence once, in reports (ADR 0010).

## Implemented now (Milestone 7)

```
customer_changes_synthetic CSV ─► ingest (contract customer_changes_raw) ─► data/raw/ + manifest
raw.manifest + raw.customer_changes ─► stg_customer_changes (accepted files only, validated, reject_reasons)
   ─► dim_customer: dedupe → newest file wins per instant → drop no-op changes → versions
        [valid_from, valid_to) in UTC; "not yet known" version 1900 → first record (identity kept,
        attributes unknown); last to 9999; inferred + unknown members
fct_sales_lines.customer_key = version where valid_from <= invoice_ts_utc < valid_to
```

| Table | Grain | Key |
|---|---|---|
| `stg_customer_changes` | one row of an accepted feed file | (file, row values) |
| `dim_customer` | one version of a customer's country + segment | `customer_key` = md5(customer_id \| valid_from)[:16] |

## Implemented now (Milestone 8)

```
fct_sales_lines + dims ─► macros/money.sql (net_sales, gbp: one definition)
   ├─► mart_sales_daily        one date (zeros for quiet days)
   ├─► mart_sales_monthly      one month (gross, cancellations, net, excluded, rate)
   ├─► mart_product_monthly    product × month
   └─► mart_customer_summary   one customer_id (current attributes)
reconcile: raw − rejected = staged − (awaiting backfill, superseded, withheld) = current = fact → marts (exact)
report:    reports/retail_report.md (marts + data quality + reconciliation + definitions)
sql/:      7 runnable example queries, each tested
```

## Implemented now (Milestone 9)

```
python -m retail_warehouse run      (lock: data/runs/.lock)
  ingest          data/inbox/<source>/*.csv → raw, then → _ingested/
  stage           new sales files → Parquet
  refresh_current incremental; pending backfill → needs attention
  dbt_build       separate process → data/warehouse/candidates/<run_id>.duckdb
  reconcile       against the candidate; pending-backfill months are explained differences
  schema_check    candidate vs published; removed/retyped mart columns block publishing
  publish         copy old → retail.previous.duckdb; os.replace(candidate → retail.duckdb)
  report          reports/retail_report.md from the published warehouse
records: data/runs/<run_id>/run.json, runs.jsonl, metrics.jsonl, schema_changes.jsonl
retries: transient errors only, 3 attempts, backoff 1 s, 2 s, 4 s
exit:    0 succeeded · 3 needs attention (published) · 1 failed (nothing published)
```

## Implemented now (Milestone 10)

```
drill        8 incidents in a sandbox → detected? → runbook recovery → healthy?   docs/drill_results.md
rollback     retail.previous.duckdb → retail.duckdb (atomic; replaced build kept as retail.rolled_back.duckdb)
benchmark    10k / 100k / 500k generated rows: incremental vs full refresh (identical), stage timings   docs/benchmark.md
lineage      dbt manifest + Python layers + report/sql consumers → Mermaid; net sales column trace (checked)   docs/lineage.md
test-report  pytest JUnit XML + latest dbt run_results → by area, warnings explained, known gaps   docs/test_report.md
fetch-uci    UCI zip → xlsx (stdlib zip + XML) → first 50k rows as CSV → data/uci/inbox (separate folders)
```

Fixes found by the drills, the benchmark and the real data (ADR 0014):

| Found by | Problem | Now |
|---|---|---|
| D3 | a sale dated 2031 moved the watermark to 2031 in a "succeeded" run | staging rejects `invoice_after_file_received` |
| D4 | a crashed run's lock was taken over silently | notice; run needs attention |
| D5 | lost rows counted as "withheld" (a remainder) | each missing row classified on its own terms; else **lost** → fail |
| D6 | an unreadable published warehouse blocked every run | publish the checked candidate; never overwrite a good previous build |
| D8 | no way back from a bad publish | `rollback` |
| benchmark | zero rejected rows → dbt source matched no files | always write a (possibly empty) rejected part |
| real data | no customer feed → dbt source matched no files | header-only fallback file |
| real data | relative `--runs-root` → dbt results in the wrong folder | runner resolves paths |
| real data | report said "Synthetic data" on real data | banner from the manifest, with attribution |

Operating guide: [runbook.md](runbook.md).

After the Milestone 10 review (ADR 0015):

```
dim_product.line_type   reference seed (exceptions, with reasons) → standard product shape → unclassified
fct line_category       document type (invoice prefix) × line type; fees, vouchers, unclassified outside net sales
reconcile               unclassified lines: notice; above 1% of net sales: fail
run                     current layer rebuilt in FULL by default (--incremental keeps the watermark)
restatement_check       past months whose totals changed → notice with before/after, restatements.jsonl
```

Full UCI dataset (ADR 0016): 541,909 rows in 27.6 s, 0 rejects, all lines £9,747,747.93 (matches the published total). Added: a `manual` line type (M, S), `is_reversed_order` (exact mirror cancellation within 60 minutes) with a second cancellation rate, `DCGS` → product. Staging works in chunks of 50,000 rows (ADR 0017): 1.25 GB → 641 MB peak for the full file, output byte-identical. `retract` takes an ingestion out of use with a manifest line (ADR 0018); bytes are kept.

## Future production extensions (not implemented)

- Object storage with retention locks instead of local read-only files.
- A real scheduler or orchestrator instead of the local runner.
- Concurrent writers (the manifest assumes one writer at a time).
