# ADR 0008: Incremental current layer: invoice-level supersede, watermark + lookback, pending backfill

- **Status:** accepted
- **Date:** 2026-12-01

## Context

New raw files keep arriving: new sales, sales that arrive late, and corrected re-sends of earlier invoices. Staging keeps every version of every file (ADR 0007). Reports need one version of each invoice, the latest. Rebuilding everything on every run is simple but grows with history. Rebuilding only "recent" data is cheap but can miss older changes.

## Decision

**1. A `current` layer with the latest version of every invoice**

```
data/current/sales_lines/invoice_month=YYYY-MM/data.parquet   one file per month
data/current/_state.json                                      watermark, processed files, pending backfill
data/current/refresh_log.jsonl                                one entry per refresh
```

**2. Supersede whole invoices, not single lines**

The **newest valid version** of an invoice is published: the newest accepted raw file (by manifest order, not file timestamps) whose lines for that invoice were *all* accepted by staging. All of the invoice's lines come from that file; older versions are hidden.

- Why not line by line on `line_key`? A re-send that *drops* a line has no row to match, so the old line would survive forever. Reordered lines would also swap occurrence numbers (ADR 0005). Whole-invoice replacement avoids both.
- **A version with a rejected line is incomplete, so it isn't published.** An invalid replacement (quantity `"four"`) doesn't prove the old valid line should disappear. The last valid version stays published, and the invoice is listed as an **unresolved correction** in `_state.json` with the published lines and amount, the rejected file, its arrival time, record numbers and reasons. `refresh-current` prints it and exits with code `3` until a newer valid version arrives. The list is recomputed from the data on every run, so it clears itself.
  - *Revised the same day* after review. The first version hid the invoice entirely. That made a sales total silently too low, and nothing marked it as unresolved. For totals and reconciliation, a clearly flagged stale value is safer than a silent gap. If the business decides that any correction voids the old version, even an invalid one, that would be a different, explicit rule.
  - An invoice with no valid version at all (for example, every malformed-fixture invoice) is a plain reject, not an unresolved correction. A brand-new invoice with one bad line among good ones isn't published at all: a partial invoice is still an incomplete version.
- `line_key` is still used to *describe* each correction (added, removed, changed lines with old and new quantity and amount).
- **Assumption:** the source re-sends complete invoices. A whole invoice can't be deleted (there's no "tombstone" record). Both are documented limits.

**3. Three refresh modes**

| Mode | When | Rebuilds | Moves the watermark |
|---|---|---|---|
| `full` | first run, or `--full` | every month | yes |
| `incremental` | default; only if new staged files exist | months from `watermark − lookback_days` onward | yes |
| `backfill` | `--backfill-from/--backfill-to` | exactly that range (at most 24 months) | no |

- **Watermark** = latest `invoice_date_local` published. It never moves backward.
- **Lookback** = 7 days by default (`--lookback-days`). The window is rounded down to the start of its month, because a month is the unit we rewrite.
- **Pending backfill:** when new files change months *before* the window (very late rows, or corrections to old invoices), those months are **not** rebuilt. They're recorded in `_state.json` with counts, printed on every run until fixed, and the command exits with code `3`. This makes the watermark's blind spot visible instead of silent.
- Why not rebuild those months automatically? Here we *can* see them, because files tell us which months they touch. Many real sources can only be asked "what changed since time X?", and then you can't. Changing an old, already-reported month (December revenue, say) is also a decision worth making on purpose. So the run reports it, and a person runs a bounded backfill.

**4. Verification against a full rebuild**

`verify-current` computes the full rebuild in memory and compares it with what's published, **row by row** (`EXCEPT ALL` over every column), per month. Counts alone aren't enough: after delivery 02, Dec + Jan had 175 rows on both sides, but the amounts were £11.70 and £8.85 off.

**5. Crash safety**

Month files are written first (temp file + atomic rename), the state last. If a run dies in between, the next run treats the same files as new and rewrites the same months with byte-identical output. At-least-once processing plus idempotent writes gives the effect of exactly-once.

**6. File-level incremental staging**

`stage` now skips files already in `staging_log.jsonl`. Raw files are immutable, so a staged file never needs staging again unless the rules change; then `stage --all` re-stages everything.

## Consequences

- Measured on 2026-12-01 (fixture scale, 182 rows): each refresh took 0.03–0.05 s and peaked around 85–90 MiB.
  - *Since ADR 0015 the runner rebuilds in full by default* (the saving didn't pay for the complexity); this incremental mode stays available with `run --incremental` and `refresh-current`.
  - At scale (Milestone 10, [benchmark](../benchmark.md)): with 500,000 rows of history, an incremental refresh took 0.19 s against 0.72 s for a full rebuild, with identical results.
- Every refresh reads all staged *keys* (invoice number + file) to decide ownership. That's cheap at 50,000 rows; at much larger scale ownership would be stored and updated incrementally too.
- Same-pipeline output is byte-identical. Two separate pipelines differ only in `ingestion_id` (it contains the ingestion time).
- A wrong future date in the source would push the watermark too far forward, making on-time rows look "late". Milestone 10's incident drills cover this.
  - *Confirmed by drill D3, then fixed:* one sale dated 2031 moved the watermark to 2031-01-15 in a run that reported `succeeded`, and every later delivery became pending backfill. Staging now rejects a sale timestamped after its file was received (`invoice_after_file_received`, ADR 0014).
- Like staging, a month file is swapped one at a time; Milestone 9 adds publish-after-checks.
