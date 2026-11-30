# Learning journal

All results are from real runs. Environment: macOS 27.0.1, Apple M5, 16 GB RAM (the brief says M3 / 8 GB; the design still targets 8 GB), Python 3.14.6.

## Milestone 1: raw landing (2026-11-30)

**Setup checks**

- Official sources checked: dbt Python compatibility matrix, dbt install and v2 upgrade guides, PyPI for dbt-core and dbt-duckdb, dbt-duckdb release notes, pip `lock` docs, and the UCI dataset page. Decisions are in ADR 0001 and ADR 0002.
- Installed 64 locked packages with `--require-hashes` in 18.7 s.
- dbt smoke test: dbt 1.12.7 + dbt-duckdb 1.11.1 + DuckDB 1.5.5 built a model from Parquet; 3/3 passed; money stayed `DECIMAL`.

**Decisions**

- The raw layer is content-addressed, append-only and read-only (ADR 0003).
- Raw stores text only; parsing and rules wait for staging.
- The synthetic fixture uses invoice numbers 900001+, customer IDs 90001+ and "SYNTHETIC" in every description, so it can never be confused with the real UCI data.

**What we saw in the data**

- Fixture v1: 176 rows, 78 invoices, 17 scenarios. SHA-256 `7a87276f…`, identical across two generations.
- DuckDB's automatic type guessing chose `UnitPrice DOUBLE` and `CustomerID DOUBLE` (the latter because of `"90008.0"`). Staging must declare types itself, not trust detection.
- `3 × 1.255` as DOUBLE gives `3.7649999999999997`; as DECIMAL, `3.765`. `0.1 + 0.2 = 0.3` is `false` in floating point.
- `(InvoiceNo, StockCode)` isn't unique: invoice 900002 has product 90003 three times (quantities 10, 10, 4). Two of those lines are identical, a *genuine repeated line*.
- Counts: 30 lines without a customer, 3 negative quantities, 3 prices ≤ 0, 2 cancellation lines, 1 adjustment (`A` prefix).
- **Surprise:** storing files under `sha256=<hash>/` made DuckDB add a `sha256` column (Hive partition detection). Renamed to `sha256-<hash>/` and added a test.
- The UCI page reports "missing values: none", yet the real file has empty `CustomerID`s. Metadata can be wrong; check the data itself.

**Result:** 21 tests passed. Ingest → accepted; re-ingest → `duplicate_ingestion` with no second copy; `verify-raw` OK.

**Next:** Milestone 2, contracts and row identity: typed parsing with Decimal, stable source-row IDs, accept/reject with reasons, and timestamp rules (including the 2011-03-27 01:30 time that doesn't exist in UK local time).
