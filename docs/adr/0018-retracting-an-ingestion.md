# ADR 0018: Retracting a raw ingestion

- **Status:** accepted
- **Date:** 2026-12-01
- **Revises:** ADR 0003 (raw layer), ADR 0013 (which noted "no way to retract a raw ingestion")

## Context

The raw layer never deletes or edits a stored file, and the manifest is append-only (ADR 0003). That's what makes it trustworthy, but it left no way out when a file should never have been used: real data dropped into the synthetic folder (runbook A8), test data, or a file the source withdraws. The only recovery was rebuilding a whole data folder from its source files.

## Decision

**1. A retraction is one more manifest line, not a deletion.** `python -m retail_warehouse retract <ingestion_id> --reason "..."` appends:

```json
{"record_type": "retraction", "retraction_id": "ret_…", "retracts": "<ingestion_id>",
 "status": "retraction", "reason": "…", "retracted_at_utc": "…", "source_name": "…",
 "contract": "…", "sha256": "…", "original_filename": "…"}
```

- The stored bytes and the original manifest line are untouched; `verify-raw` still checks them.
- Only **accepted** ingestions can be retracted, because only they are used.
- Each ingestion can be retracted once, and a reason is required.

**2. Readers see the retraction without each needing new logic.**

- `Manifest.records()` reports a retracted ingestion with status `retracted`, keeping its earlier status and the retraction's reason alongside.
- Every Python reader already uses only `accepted` files, so all of them now skip it: staging, the current layer, reconciliation, and the report banner.
- dbt reads the manifest directly, so `stg_customer_changes` excludes ingestions named by a retraction line.
- The dbt source lists the manifest's columns explicitly, so `retracts` exists before the first retraction. It uses `struct_pack(...)`, not a `{...}` literal: dbt-duckdb fills `{name}` placeholders in `external_location`, and braces raised `KeyError: 'ingestion_id'`.

**3. Derived data is cleaned up at once; the next run does the rest.**

- `retract` removes the file's staging parts, unless another accepted ingestion has the same bytes.
- The next `run` rebuilds the current layer, by default in full. In incremental mode, `refresh_current` switches to a full rebuild when a file it processed before is no longer staged, because the file's rows could be in any month and the watermark can't scope the fix.
- The restatement check names the past months that change.
- The retraction is logged in `runs.jsonl` and takes the run lock, so it can't race a run.

**4. A retraction sticks.** Identical bytes delivered again are a duplicate of the retracted ingestion (content addressing, ADR 0003), so they stay out, and the run notes it. To use the data after all, the source sends a corrected file with different bytes.

## Consequences

- Tests check the following:
  - a retracted delivery leaves every layer; net sales return exactly to the value before it arrived, and the restatement check names October;
  - an incremental refresh switches to full;
  - identical bytes delivered again stay out;
  - recovery from a mixed synthetic/real load, the runbook A8 recovery, is now a test;
  - a retracted customer-feed file leaves `dim_customer`'s input;
  - validation (unknown, not accepted, twice, no reason);
  - the CLI.
- `manifest --ids` shows ingestion IDs and retraction reasons. The report lists retracted ingestions under data quality. Runbook A10.
- **Not built:** an un-retract command. Undoing a mistaken retraction would mean another manifest line type, and the case seemed rarer than the complexity it adds.
- Retraction is for files that should never have been used. A *correction* still arrives as a new file whose invoices supersede the old ones (ADR 0008).
