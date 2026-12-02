# ADR 0012: Marts with one net-sales definition, a reconciliation chain, and a self-checking report

- **Status:** accepted
- **Date:** 2026-12-01

## Context

The warehouse (ADR 0010, 0011) is built for flexibility. People need fixed answers to recurring questions, with the business definitions applied the same way every time, and they need a reason to trust those answers.

## Decision

**1. One definition, written once.** `dbt/macros/money.sql` defines

- `net_sales` = product sales + service charges + cancellations. **Not subtracted:** bad-debt write-offs (a separate credit loss, see below) and stock adjustments (inventory, zero value here).
  - *Revised by ADR 0015:* product sales + service charges (net of refunds) + **discounts** + **product** cancellations. Also outside net sales: fees, gift vouchers, unclassified codes, each shown in the headline. Unclassified lines above 1% of net sales fail reconciliation.
- `net_sales_after_bad_debt` = net sales + bad-debt write-offs (negative): a **named management measure**.
- `gbp(x)` = `round(x, 2)` as `DECIMAL(18,2)`: totals rounded to pence once, half away from zero.

Every mart uses the macros, so changing the definition changes every mart together.

**Revenue vs bad debt** (*added the same day* after review). Net sales keeps a sale even if its debt is later written off: broadly, under IFRS 15 revenue reflects the goods transferred and the consideration expected, while a later write-off is a separate credit loss (IFRS 9). Both teams get their number from the same records through a visible bridge in the monthly mart and the report: net sales, bad-debt write-offs, net sales after bad debt. In the fixture the `A900007` write-off isn't linked to any sale, so it can't be attributed to the sale it relates to.

**2. Four marts** (tables, schema `main_marts`, contracts enforced):

| Mart | Grain | Notes |
|---|---|---|
| `mart_sales_daily` | one calendar date | days without sales are zeros, not missing rows |
| `mart_sales_monthly` | one month of `dim_date` | gross, cancellations, net, bad-debt write-offs, net after bad debt, cancellation rate, customers |
| `mart_product_monthly` | product × month with any line | units sold and cancelled, gross, net |
| `mart_customer_summary` | one known customer ID | current attributes ("as is"), first and last purchase, moved country |

- Customers are counted by **`customer_id`**, never `customer_key`: 12 customers, but 17 keys on the fact (moves and not-yet-known versions).
- A rate with nothing to divide by is **NULL**, not 0%.
- Each mart carries an exact `net_sales_exact` column for reconciliation.

**3. Reconciliation chain** (`python -m retail_warehouse reconcile`, `reconcile.py`). Computed from the stored files and tables themselves, not from logs:

```
raw records − rejected = staged accepted − awaiting backfill − superseded − withheld = current = fact → marts
```

Every difference has a name. Checks: each raw file fully staged; staged − named differences = current exactly (rows and money), where each staged row missing from current is classified *on its own terms* (awaiting backfill: its month is pending; superseded: current holds another version of the invoice; withheld: every version of the invoice had a rejected line) and anything else is **lost** and fails the check (Milestone 10: a remainder-based "withheld" had absorbed a deleted partition, drill D5); current = full rebuild (months recorded as pending backfill count as explained, see ADR 0013); fact = current (otherwise **the warehouse is stale**); marts = fact on exact totals. Pending backfills and unresolved corrections are listed as notices. Exit code 1 on any failed check.

**4. SQL examples** in `sql/`, one question per file with the reasoning in comments. Each is run by pytest against a freshly built warehouse. Comments contain no semicolons, because many tools split scripts on `;` blindly.

**5. Report** (`python -m retail_warehouse report` → `reports/retail_report.md`, gitignored). Headline, months, top products (service lines listed separately), customers, data quality, the reconciliation itself, and definitions. Its banner names the source from the manifest: synthetic, or the real source's attribution and license (Milestone 10; it used to say synthetic regardless). If reconciliation fails, the report is still written but starts with a warning, and the command exits 1, so a scheduler won't publish it. Written atomically.

## Consequences

- Real data, 2026-12-01: 200 raw records → 14 rejected → 186 staged → 4 superseded → 182 current = fact; net sales £12,574.91 = fact total £11,074.91 + £1,500.00 of excluded bad debt.
- **Rounding bug found by reading the report:** the headline said £12,574.91 and the reconciliation £12,574.90. The exact value is 12,574.905; DuckDB rounds half away from zero, while Python's `f"{x:.2f}"` on a `Decimal` rounds half to even. `report.gbp()` now uses `ROUND_HALF_UP` on the absolute value, and tests pin it (`2.345` → `£2.35`).
- The marts make the data's oddities visible: December's cancellation rate is 93%; the top line by net sales is a single £4,999.99 manual entry; the best-selling item by units (90007) nets £272.
- Measured: `dbt build` 11 models, 81 data tests, 3 unit tests; dbt's work 1.6 s, 3.6 s wall-clock, peak ≈ 272 MiB; warehouse 5.3 MB. `report` (including reconciliation) 0.2 s.
- Reconciliation proves internal consistency from raw onward. It can't prove the source itself is complete; that would need control totals from the sender, which this source doesn't provide.
