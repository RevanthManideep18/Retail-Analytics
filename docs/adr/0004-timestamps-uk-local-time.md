# ADR 0004: Source timestamps are UK local wall-clock time

- **Status:** accepted
- **Date:** 2026-11-30

## Context

`InvoiceDate` carries no time zone. The UCI page describes a UK-based retailer but doesn't say which zone the timestamps use. A naive timestamp can't be compared with other times or bucketed reliably until we decide what it means.

## Decision

- **Assumption:** `InvoiceDate` is the retailer's local wall-clock time in `Europe/London` (GMT in winter, BST = UTC+1 in summer). This can't be verified from the data and is recorded as an assumption, not a fact.
- Staging keeps three columns:
  - `invoice_ts_local`: the wall-clock time unchanged (what the source said)
  - `invoice_ts_utc`: the instant, for ordering and cross-system comparison
  - `invoice_date_local`: the UK business date, used for daily reporting
- **Daylight-saving edge cases** (checked with Python `zoneinfo` on 2026-11-30):
  - *Spring gap* (2011-03-27, clocks 01:00 → 02:00): 01:30 never existed. Resolved with the pre-change offset (GMT), giving 01:30 UTC, and flagged `nonexistent_local_time`.
  - *Autumn overlap* (2011-10-30, clocks 02:00 → 01:00): 01:30 happened twice. Resolved as the first occurrence (BST), giving 00:30 UTC, and flagged `ambiguous_local_time`.
  - Both use `fold=0` (the earlier offset). The row is accepted and the choice is visible in its flags.
- Only the exact format `YYYY-MM-DD HH:MM:SS` is accepted; others (for example day-first `10/12/2010 09:08`) are rejected. Guessing day-first versus month-first is a classic silent error.

## Consequences

- If the timestamps turn out to be UTC, only `invoice_ts_utc` changes, and only for the summer (BST) rows; `invoice_ts_local` and daily reports by local date are unaffected.
- Reports by day use `invoice_date_local`, so a 23:30 sale on 31 December stays in December.
- `zoneinfo` needs time zone data; macOS includes it. On Windows, add the `tzdata` package (future note).
