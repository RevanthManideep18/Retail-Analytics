# ADR 0017: Staging large files in chunks

- **Status:** accepted
- **Date:** 2026-12-01
- **Revises:** ADR 0007 (Parquet staging), ADR 0016 (which left memory unchanged)

## Context

Python staging built every row of a file as Python objects before writing anything. For the full UCI file (541,909 rows, 47 MB of CSV), staging alone peaked at **1.25 GB**. Memory grew with file size, so a file a few times larger would no longer fit in the 8 GB target.

## Decision

**1. Validate in chunks.** `stage_file_chunks` streams the CSV and yields one `StagingResult` per `chunk_rows` records (default **50,000**, `stage --chunk-rows N`). The runner and `stage` use it. `stage_file` and `stage_ingestion` still return the whole file in one result, for small files, tests and previews.

**2. One piece of state crosses chunks: the `line_key` counter.** A key's number counts earlier records with the same invoice and stock code *anywhere in the file*, so a repeated line split across two chunks still gets `…|2`. Nothing else depends on other rows, so chunking can't change a value.

**3. Each chunk goes straight into DuckDB.** `write_staging` accepts a whole result or an iterable of chunks:

- Each chunk is handed over as typed JSON Lines (decimals as text, as before) and appended to DuckDB tables.
- Python keeps only running totals: counts, reject reasons, flags.
- DuckDB stores the rows compactly and spills to disk beyond its 2 GB memory limit.
- The month split and the Parquet writing happen once, at the end, ordered by record number.
- All chunks must come from the same source file.

**4. The output doesn't depend on the chunk size.** A test stages both fixtures with chunk sizes 1, 7 and 50,000 and requires byte-identical Parquet files and identical counts. Chunk size 1 separates S02's repeated lines, testing the carried-over counter. The staging log records `chunks`.

## Consequences

| Full UCI file | Chunks | Peak memory | Time | Parquet output |
|---|---:|---:|---:|---|
| before | 1 | 1,247 MB | 17.4 s | |
| `--chunk-rows 50000` (default) | 11 | **641 MB** | 16.0 s | byte-identical to before |
| `--chunk-rows 10000` | 55 | 539 MB | 16.2 s | byte-identical to before |

- The remaining memory is mostly DuckDB holding the file's rows until the Parquet is written. It's capped by DuckDB's memory limit (it spills to disk), not by Python. The other thing that still grows with the file is the `line_key` counter, which has one small entry per distinct invoice and stock code.
- The benchmark's peak memory barely changed (1,465 → 1,430 MiB at 500k rows): its history is one file per month, about 42,000 rows each, smaller than one chunk, and its figure is the whole benchmark process's peak across every stage. Chunking helps where a *single file* is large.
- Smaller chunks save a little more memory and cost almost no time; 50,000 keeps the number of DuckDB inserts small.
- Not changed: a file is still written as a whole (one Parquet file per month per source file, swapped in at the end), so a crash mid-file leaves no partial output. Deliveries split by day or month remain the more realistic shape for a source and keep each run small.
