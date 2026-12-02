# ADR 0007: Partitioned Parquet staging, one file per month per source file

- **Status:** accepted
- **Date:** 2026-11-30

## Context

Staged rows must keep exact types, be cheap to query by period, and be rewritten safely when a source file is re-staged. Several raw files can contribute rows to the same month.

## Decision

**Layout**

```
data/staging/sales_lines/invoice_month=YYYY-MM/part-<file sha256[:16]>.parquet
data/staging/rejected_lines/part-<file sha256[:16]>.parquet
data/staging/staging_log.jsonl
```

- **Partition key:** `invoice_month` from `invoice_date_local` (UK business date). It's Hive-style (`key=value` folders) on purpose; ADR 0003 explains why raw folders avoid that convention.
- **Month, not day:** the real dataset spans about 13 months and at most 50,000 rows. Daily partitions would create hundreds of tiny files. Measured on the fixture: 6 small Parquet files (24,863 bytes) were *larger* than the two CSVs (16,437 bytes), because per-file metadata dominates at small sizes.
- **One file per (month, source file):** re-staging a source rewrites only its own parts; other sources in the same month are untouched. Parts it no longer produces are deleted. Each file is written to a temp path and then atomically renamed.
- **Rejects** go to their own Parquet file per source, with the original text as `JSON` and `reasons VARCHAR[]`. They have no trustworthy date, so they aren't partitioned by month.
- **Types come from the staging contract** (`columns[].type`), never from detection.
- **Typed hand-off:** rows go from Python to DuckDB through a JSON Lines file with decimals as strings, read with `read_json(columns = {...})`. Measured on 2026-11-30 with 50,000 rows: `executemany` took 42.25 s, `read_json` 0.02 s, and the resulting tables were identical.
- **Determinism:** rows are ordered by `source_record_number` and no timestamps are written into the files, so identical input gives byte-identical Parquet (checked with SHA-256). `staged_at_utc` lives in the log instead.
- **Resources:** each DuckDB connection sets `memory_limit = '2GB'` (DuckDB spills to disk beyond it). The log records elapsed time and the process's peak RSS. That's a measurement, not a guarantee; the staging run peaked around 60 MiB.

## Consequences

- Queries filtering on `invoice_month` read only matching folders (DuckDB `EXPLAIN ANALYZE`: 5 files read without a filter, 1 with `invoice_month = '2011-03'`).
- **Limitation:** a source's month files are swapped one at a time, so a reader running *during* a re-stage could briefly see a mix of old and new parts for that source. Milestone 9 adds publish-after-checks for the reporting dataset.
- **Limitation:** Python holds one source file's staged rows in memory before the hand-off. That's fine at 50,000 rows; larger files would need chunked staging.
- Corrections (a new raw file that replaces an earlier one) produce *new* part files alongside the old ones. Choosing the current version of each `line_key` is Milestone 4's job.
- *Milestone 10, ADR 0017:* files are now validated in chunks (default 50,000 records) and loaded into DuckDB chunk by chunk, so Python memory no longer grows with file size; the Parquet output is byte-identical whatever the chunk size.
