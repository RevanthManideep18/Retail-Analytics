# ADR 0010: Dimensional model: dim_date, dim_product, fct_sales_lines; money and cancellation rules

- **Status:** accepted
- **Date:** 2026-12-01

## Context

Reports ask questions like "product sales per month", "cancellations per product", "sales on weekends". A star schema (one fact table of events, surrounded by dimension tables of context) makes those questions simple joins and sums. Before building, every table needs a written **grain**, and money needs written rules: which lines count as what, signs, and rounding.

## Decision

**Grain of every table**

| Table | Grain | Key | Materialized |
|---|---|---|---|
| `dim_date` | one calendar date, whole months from first to last month with sales, **including days without sales** | `date_key` (yyyymmdd integer) | table |
| `dim_product` | one stock code | `product_key` = first 16 hex of `md5(stock_code)` | table |
| `fct_sales_lines` | one line of the latest valid version of an invoice (same as `stg_sales_lines`) | `sales_line_key` = `line_key` | table |

- `invoice_no` stays on the fact as a **degenerate dimension** (an identifier with no attributes worth a table).
- `customer_id` is a natural key on the fact for now. Milestone 7 adds `dim_customer` with history (SCD Type 2).
- **Hash keys, not `row_number()`:** a counter key renumbers products when a new one arrives, silently breaking anything that stored an old key. `md5(stock_code)` is the same on every rebuild. DuckDB's `hash()` isn't used because its output isn't guaranteed stable across versions.
- Warehouse models are **tables**: queried often, and small enough to rebuild in full on every `dbt build`, so a backfill is picked up on the next build.

**Product description rule.** One stock code can carry several descriptions (blanks, typos, warehouse notes). `dim_product` takes the most frequent non-empty description on *real sales* (sale invoice, quantity > 0, price > 0); ties go to the description used most recently; codes never really sold fall back to the most frequent description on any line. Fixture result: 90007 is "GLASS STAR CANDLE", not "damaged"; 90001 ignores its blank line. `description_variants` records how many were seen.

**Line categories and money**

| `line_category` | Rule (first match wins) | Measure column | Sign |
|---|---|---|---|
| `cancellation` | `C` invoice | `cancellation_amount`, `cancelled_quantity` (positive) | amount ≤ 0 |
| `adjustment` | `A` invoice (bad debt) | `adjustment_amount` | usually < 0 |
| `stock_adjustment` | other invoice, quantity < 0 | `stock_adjustment_amount` | usually 0 (price 0) |
| `service_charge` | non-product code (POST, M, …) | `service_charge_amount` | ≥ 0 |
| `product_sale` | everything else | `product_sales_amount`, `sold_quantity` | ≥ 0 |

> **Revised by ADR 0015 (Milestone 10 review):** a `C` invoice made *every* line a cancellation, so on real data Amazon fees were 75% of "cancellations". The category is now **document type × line type**: the line type comes from `dim_product` (a reviewed reference of exceptions, else the standard product shape, else `unclassified`). Only product lines on C invoices are cancellations; service lines become `service_refund`; fees, gift vouchers and unclassified codes get their own categories and columns, outside net sales.

- Each line's amount goes into **exactly one** measure, so the five always add up to `line_amount` (tested on every row).
- **Cancellations count on the date they happened**, as negative amounts. The source has no link from a cancellation to the sale it cancels, so they can't be moved back to the sale's date. Matching them by customer, product and quantity would be a guess; it isn't done.
  - *Narrow exception, ADR 0016:* an exact mirror image (same customer, code, quantity, price) within 60 minutes is flagged as a reversed order. It isn't moved or removed; a second cancellation rate leaves it out.
- **Rounding:** amounts stay exact `DECIMAL(18,3)` in the fact. Reports round **totals** to pence once, at the end. Measured: 1,000 lines of 3 × £1.255 give £3,765.00 rounded once, £3,770.00 rounded per line.
- Which measures make up "net revenue" (for example, product sales + service charges + cancellations, excluding bad-debt adjustments) is a reporting definition, decided with the marts in Milestone 8.

**Tests:** grain (`unique` on every key), keys resolve (`relationships` from the fact to both dimensions), the calendar has no gaps, measures add up and have the right signs, a unit test for the description rule, and a **reconciliation** test: the fact has the same row count, quantity and amount as `stg_sales_lines`.

## Consequences

- Measured 2026-12-01: 5 models, 53 data tests, 2 unit tests; dbt's work 1.2 s, 3.5 s wall-clock, peak ≈ 236 MiB. Warehouse file 2.1 MB.
- December's product sales are £72,856, of which £68,011 was cancelled (mostly the 80,000-candle order). Reports must show gross and net, or December looks eight times bigger than it was.
- **Fan-out** (tested by breaking `dim_product` on purpose): a dimension with two rows for one key duplicates fact lines, yet every key still resolves, so a `relationships` test passes. The reconciliation and `unique` tests catch it.
- `dbt build` refuses to build the fact when a dimension's tests fail. `dbt run` followed by `dbt test` builds the broken fact first; the pipeline should always use `build`.
- A full-table rebuild on every run is fine at 50,000 rows. Much larger data would need incremental models, which bring back the watermark questions of Milestone 4.
