# Retail Analytics Warehouse

A production-inspired, local batch data platform for learning data engineering. The goal: trustworthy sales, cancellation, product and customer reports from messy transaction data.

Built with Python, DuckDB, Parquet, dbt and pytest. The default path needs no cloud, credentials, Docker or network: it runs on a deterministic **synthetic** fixture. The real [UCI Online Retail](https://doi.org/10.24432/C5BW33) dataset (CC BY 4.0) will be an optional download in a later milestone. See [docs/sources.md](docs/sources.md) for attribution.

**Status: Milestone 1 of 10 (raw landing) is implemented.** See [docs/architecture.md](docs/architecture.md) for the full plan.

## Setup

Requires Python 3.11+ (tested on 3.14.6, macOS arm64).

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install --require-hashes -r requirements.lock
.venv/bin/python -m pip install --no-deps -e .
```

Pinned: DuckDB 1.5.5, dbt-core 1.12.7, dbt-duckdb 1.11.1, pytest 9.2.0. `requirements.lock` holds all 64 packages with hashes. Why these versions: [ADR 0001](docs/adr/0001-python-environment-and-lockfile.md), [ADR 0002](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md).

## Commands (Milestone 1)

```bash
.venv/bin/python -m retail_warehouse generate-fixture       # rewrite the synthetic CSV (byte-identical every time)
.venv/bin/python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
.venv/bin/python -m retail_warehouse manifest               # list every ingestion attempt
.venv/bin/python -m retail_warehouse verify-raw             # re-hash stored files against the manifest
.venv/bin/python -m pytest                                  # 21 offline tests
```

`ingest` exit codes: `0` accepted or repeated (safe no-op), `2` stored but rejected (schema or encoding), `1` nothing recorded (missing file, unknown source).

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

## Docs

- [Architecture and plan](docs/architecture.md)
- [Glossary](docs/glossary.md)
- [Learning journal](docs/learning_journal.md)
- Architecture decision records: [0001 environment](docs/adr/0001-python-environment-and-lockfile.md), [0002 dbt and DuckDB versions](docs/adr/0002-dbt-core-v1-with-duckdb-1-5.md), [0003 raw layer](docs/adr/0003-content-addressed-raw-layer.md)
- [Data sources and attribution](docs/sources.md)
- Contracts: [`contracts/online_retail_raw.v1.json`](contracts/online_retail_raw.v1.json), [`contracts/sources.json`](contracts/sources.json)
