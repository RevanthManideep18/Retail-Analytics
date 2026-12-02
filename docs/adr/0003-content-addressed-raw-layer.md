# ADR 0003: Content-addressed, append-only raw layer

- **Status:** accepted
- **Date:** 2026-11-30

## Context

Every later number must be traceable to the exact bytes it came from. Files may be re-sent unchanged, re-sent corrected, or arrive with a different layout.

## Decision

- Store each file at `data/raw/<source>/sha256-<hash>/<original name>`, read-only, copied via a temp file + atomic rename + hash check.
- Record **every ingestion attempt** in `data/raw/manifest.jsonl` (append-only, fsynced), plus `metadata.json` next to each stored file.
- Each record holds: ingestion ID, UTC ingestion time, source name, synthetic flag, origin, license, attribution, original path, filename and modified time, SHA-256, byte size, row count, header, contract name, schema version, schema diff, status and stored path.
- Same source + same hash = `duplicate_ingestion`: recorded, never copied again.
- A header that matches no contract version is stored anyway and marked `rejected_schema`, with a diff (missing, unexpected or reordered columns). Bytes that can't be decoded are marked `rejected_unreadable`.
- Raw never parses values or removes rows. Identical rows *inside* a file are kept; staging decides what they mean.
- Folder names use `sha256-<hash>`, **not** `sha256=<hash>`. A real check showed DuckDB treats `key=value` folders as Hive partitions and silently adds a `sha256` column to every row read.

## Consequences

- Re-sending a file can never double-count rows: staging reads only `accepted` records.
- A corrected file (any byte changed) is a new raw file. How corrections replace earlier rows is a staging and loading concern (Milestone 4).
- `verify-raw` can prove at any time that stored files are unchanged.
- **Limit:** the hash detects identical *bytes*. The same rows saved with different line endings or quoting would count as a new file; row-level identity (Milestone 2) handles that.
- **Future extension:** object storage with object-lock or retention policies instead of local `chmod`.
- *Later, ADR 0018:* a file that should never have been used is **retracted**, not deleted: one more manifest line names the ingestion, readers see it as `retracted`, and its bytes stay verifiable.
