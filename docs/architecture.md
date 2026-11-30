# Architecture and plan

## Target architecture

```mermaid
flowchart TD
    GEN["Synthetic generator<br/>(seeded, offline default)"] --> ING
    UCI["UCI Online Retail<br/>(optional, CC BY 4.0, ≤50k rows)"] -.-> ING
    ING["1 · Raw landing<br/>hash · contract match · manifest"] --> RAW[("data/raw/<br/>immutable files + manifest.jsonl")]
    RAW --> STG["2 · Staging (Python)<br/>typed Decimal parsing · stable row IDs<br/>accept / reject with reasons"]
    STG --> PQ[("data/staging/<br/>partitioned Parquet")]
    PQ --> DBT["3 · Warehouse (dbt on DuckDB)<br/>dim_date · dim_product · dim_customer (SCD2)<br/>fct_sales_lines"]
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
| 2 | Contracts and row identity: Decimal parsing, stable source-row IDs, accept/reject reasons, timestamp rules | planned |
| 3 | Partitioned Parquet staging, idempotent partition rewrites | planned |
| 4 | Incremental loads: watermark + lookback, corrections, bounded backfill | planned |
| 5 | dbt foundations: sources, staging models, tests, contracts | planned |
| 6 | Dimensional model: date, product, sales-line fact; grain of every table; money and cancellation rules | planned |
| 7 | SCD Type 2 customers from a synthetic change feed; historical joins; overlap tests | planned |
| 8 | Marts, reconciliation, SQL examples, compact report | planned |
| 9 | Runner: run IDs, retries, stage status, CLI, safe publish, metrics, schema-change log | planned |
| 10 | Incident injection and recovery runbook, incremental vs rebuild comparison, optional real data, lineage, test report | planned |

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

## Future production extensions (not implemented)

- Object storage with retention locks instead of local read-only files.
- A real scheduler or orchestrator instead of the local runner.
- Concurrent writers (the manifest assumes one writer at a time).
