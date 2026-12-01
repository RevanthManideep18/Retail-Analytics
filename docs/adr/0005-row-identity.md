# ADR 0005: Two row identities: source_row_id and line_key

- **Status:** accepted
- **Date:** 2026-11-30

## Context

The source has no line number or line ID. `(InvoiceNo, StockCode)` isn't unique: fixture invoice 900002 has product 90003 three times, two of them identical. We must:

1. keep genuinely repeated lines as separate rows,
2. not add rows twice when the same file is re-ingested, and
3. let a corrected re-send of a file replace earlier rows (Milestone 4).

## Decision

**`source_row_id = <first 16 hex of file SHA-256>-<record number, 7 digits>`**

- The record number is the 1-based CSV record from the CSV parser, not the text line number (a quoted value can contain a newline).
- Identical lines in one file get different IDs, so requirement 1 is met.
- Re-staging the same bytes gives the same IDs. On top of that, raw ingestion never stores the same bytes twice, so requirement 2 is met.
- 16 hex characters (64 bits) keep IDs readable. The full hash is stored in `source_file_sha256`.

**`line_key = <invoice_no>|<stock_code>|<n>`**, where *n* counts how many times that invoice + stock code has appeared so far in the file (1, 2, 3…).

- It doesn't depend on the file hash, so a corrected file (one changed byte gives a new hash and new `source_row_id`s) still maps each line to the same key. That's what makes requirement 3 possible.
- It's computed for rejected rows too, so a later correction of a rejected row can be matched.

## Consequences and limits

- `line_key` assumes the source keeps the **order of lines within an invoice** when it re-sends a file. If lines are reordered, occurrence numbers can swap. That's harmless when the swapped lines are identical, but wrong otherwise. Milestone 4 will detect reordering by comparing content and document the remaining risk.
- If a corrected file *removes* a line, a later occurrence's key shifts. Handling deletions is a Milestone 4 rule.
- Truncating the hash to 64 bits makes accidental collisions vanishingly unlikely at this scale; the full hash is kept for certainty.

## Update (Milestone 4)

[ADR 0008](0008-incremental-current-layer.md) replaces corrections **per invoice**, not per line, so reordered or deleted lines no longer affect which rows are current. `line_key` is still used to describe what a correction changed (added, removed, changed lines).
