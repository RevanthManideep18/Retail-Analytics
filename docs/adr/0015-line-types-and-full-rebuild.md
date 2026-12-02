# ADR 0015: Document type vs line type; full rebuild by default, with a restatement check

- **Status:** accepted (from the learner's Milestone 10 review answers)
- **Date:** 2026-12-01
- **Revises:** ADR 0010 (line categories), ADR 0012 (net sales), ADR 0008 and 0013 (the runner's refresh mode)

## Context

Running the first 50,000 real UCI rows (ADR 0014) showed that "a `C` prefix means cancellation" was wrong for anything that isn't a product. Eight `AMAZONFEE` lines on C invoices (−£86,126) made up 75% of the "cancellation" value: the report said 12.7%, while products alone were about 2.5%. Gift vouchers and an oddly coded lamp landed in "service charges". The synthetic fixture never had a non-product line on a C invoice, so no test had seen it.

The benchmark showed that incremental refresh saves half a second per run at 500k rows, while adding a watermark, lookback, pending backfill and the failure modes that come with them.

## Decision

**1. Two separate questions** (the learner's answer):

- the **document type**: what the invoice is (`invoice_type` from the prefix: sale, cancellation, adjustment);
- the **line type**: what the stock code is (`dim_product.line_type`).

The line type is decided in this order:

1. The reviewed reference `dbt/seeds/stock_code_reference.csv`. It's a dbt seed: in git, loaded and tested by every `dbt build`, shown in the lineage. An exact match beats a prefix, and a longer prefix beats a shorter one. Each row has a **reason**.
2. Otherwise, the standard product shape (5 digits + up to 2 letters) means `product`.
3. Otherwise `unclassified`. The line type is never guessed.

The reference holds only the **exceptions** (service codes, discounts, fees, vouchers, odd-shaped products), not the thousands of standard product codes.

**2. The category combines the two** (`fct_sales_lines.line_category`):

| Line type | Sale document | Cancellation document | Adjustment document |
|---|---|---|---|
| product | product_sale (or stock_adjustment if quantity < 0) | **cancellation** | adjustment |
| service_charge | service_charge | **service_refund** | adjustment |
| discount | discount | discount | adjustment |
| fee | **fee** | **fee** | adjustment |
| gift_voucher | **gift_voucher** | **gift_voucher** | adjustment |
| unclassified | **unclassified** | **unclassified** | adjustment |
| bad_debt | adjustment | adjustment | adjustment |

**3. Net sales** = product sales + service charges (net of refunds) + discounts + product cancellations. These are **not in net sales**, each with its own column in the fact and the monthly mart, and its own line in the report's headline, so nothing disappears:

- fees (marketplace and bank charges: costs, not revenue);
- gift vouchers (stored value: a liability when sold, revenue when redeemed for goods);
- unclassified codes;
- bad debt and stock adjustments (as before).

The cancellation rate uses product cancellations only.

**4. Unclassified codes are visible, not blocking.**

- They're listed in `main_warehouse.unclassified_stock_codes` (code, description, lines, invoices, amount, first and last seen), with a dbt `warn` test.
- The run gets a notice and needs attention.
- Reconciliation **fails** the run only when their total is above **1% of net sales** (`UNCLASSIFIED_MATERIALITY`), because then the headline can't be trusted.
- *Changed from the learner's "hold the build":* holding everything for one unknown £48 line would block every other new sale, which is the day-3 problem from Milestone 9.
- To fix a row: add the code to the reference with a reason. That makes the decision deliberate and reviewable in git.

**5. The current layer is rebuilt in full on every run** (the learner's answer). `run --incremental` keeps the watermark path, which is unchanged and still tested.

**6. A restatement check replaces the pending-backfill signal** (a new stage, `restatement_check`, between `reconcile` and `schema_check`).

- A full rebuild applies a late correction at once, but silently: last December's published figures would change with no alert.
- The check compares each month's exact totals in the candidate with the published build.
- If any month **before the published build's latest month** changed, the run gets a notice with before and after, and needs attention. The change is also logged in `data/runs/restatements.jsonl`.
- The latest month itself is still filling up, so changes there are normal.
- The check also catches restatements caused by a **rule change**, not just by data. Example: the first UCI run after this decision moved December's net sales from £748,957.02 to £789,235.76.

## Consequences

- Synthetic results are unchanged: net sales £12,574.905, the same categories, no unclassified codes.
- **UCI, first 50,000 rows:**
  - net sales £840,620.50 → £914,198.42 (+£73,632.11 fees out, −£119.14 vouchers out, +£64.95 unclassified out);
  - cancellation rate 12.7% → 2.5%;
  - `S` (SAMPLES, −£64.95) is unclassified, below the 1% limit, so the run needs attention;
  - December was flagged as restated.
- With the default full rebuild there's no pending backfill, so runbook section A1 applies only to `--incremental`. The new section A6 covers restated months, and A7 covers unclassified codes.
- **Drill D5 changed meaning:** a deleted current-layer partition is now simply recreated by the next (full) run. Detection still matters for `--incremental`, which trusts what is on disk, so D5 tests both: caught at reconcile in incremental mode, repaired by a default run.
- *Revised by ADR 0016 (the full UCI run):* `M` and `S` became a `manual` line type, shown separately inside net sales; `DCGS` (prefix) became product; reversed orders are flagged.
- `M` (manual) stays a service charge, as before. It's listed in the reference with a note to review it if the source documents it otherwise.
- Reconciliation and `sql/04` compute net sales by hand to check the macro independently; both had to be updated for discounts. A missed copy was caught by a test (a discount line made "marts = fact" fail).
- The marts gained columns (`discounts_gbp`, `fees_gbp`, `gift_vouchers_gbp`, `unclassified_gbp`). Adding columns doesn't break anyone, so the schema check logged them and didn't block.
