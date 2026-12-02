# ADR 0016: The full UCI dataset: manual lines, reversed orders, the remaining codes

- **Status:** accepted
- **Date:** 2026-12-01
- **Revises:** ADR 0015 (line types), ADR 0010 (which said cancellations aren't matched to sales)

## Context

The whole UCI Online Retail dataset (541,909 rows, 1 Dec 2010 – 9 Dec 2011) was run through the pipeline in its own data folder (`data/uci/full/`, not committed):

- it published in 27.6 s with 0 rejected rows and every reconciliation check passing;
- all lines together came to **£9,747,747.93**, matching the widely published quantity × price total for the dataset to the penny, an independent check;
- peak memory was 2.1 GB, almost all of it Python staging holding the 47 MB file at once (dbt peaked at 0.7 GB).

Three things in the results didn't fit the rules made on synthetic data and the first 50,000 rows:

1. **`M` (Manual) was treated as a charge to the customer, but it's mostly credits.** There are 244 refund lines (−£146,784, including one −£38,970 credit) against 328 charges (£78,113). That made June's "service charges" negative.
2. **Two giant orders were undone within minutes:** £77,183.60 (18 Jan, cancelled 16 minutes later) and £168,469.60 (9 Dec, 12 minutes later). Net sales were right, but gross sales and the cancellation rate were inflated: December showed 28.3% cancelled.
3. **14 unclassified codes:** gift-shop `DCGS…` items and `S` (SAMPLES), −£2,721.99 in total, below the 1% limit.

## Decision

**1. A `manual` line type** for `M` and `S`. Its category is `manual_adjustment`, whatever the document type, and its amount goes in `manual_adjustment_amount`. It stays **inside** net sales, because these lines appear on customer invoices and change what the customer pays. But it has its own column and headline line, so service charges now mean postage and carriage only. `S` is 61 single-item credits on C invoices and 2 charges, entered by hand like `M`. That's inferred from the data, and the reference row says to confirm it with the source.

**2. Reversed orders** (`fct_sales_lines.is_reversed_order`). A product sale and a cancellation that is its exact mirror image are flagged as a pair: same customer, stock code, quantity and unit price, with the cancellation at most **60 minutes** later. That's an order undone (a mistake or a duplicate), not goods coming back.
- The rule is narrow on purpose. ADR 0010 refused to match cancellations to sales because loose matching is a guess; an exact mirror within the hour isn't. Anything less exact stays an ordinary cancellation.
- Matching is one-to-one: each cancellation takes its nearest sale, then each sale keeps its nearest cancellation.
- Both lines **stay** in every figure, and net sales doesn't change. The monthly mart adds `reversed_order_sales_gbp` and `cancellation_rate_excl_reversed`, and the report shows both rates.

**3. The remaining codes go in the reference:**
- **`DCGS` (prefix) → product.** Every DCGS code with a description is a product (party bags, a lamp, collars); the undescribed ones are £0 stock corrections. This replaces three exact DCGS rows.
- **`S` → manual** (decision 1).

**4. Net sales has one definition outside dbt.** Reconciliation and the report compute net sales without dbt's macro, and a copy was missed twice (discounts in ADR 0015, now manual adjustments). They now share `NET_SALES_COLUMNS` in `reconcile.py`. A test checks that the dbt macro and `sql/04` list exactly the same columns.

## Consequences

**Full UCI results after this decision:**
- net sales £9,994,753.75 (product sales £10,271,433.06, service charges £279,462.12, manual adjustments −£71,721.03, discounts −£5,696.22, cancellations −£478,724.18);
- fees −£236,629.57 and gift vouchers £685.81 sit outside it; nothing is unclassified;
- **424 reversed pairs (£278,406.57)**. Without them the cancellation rate is **2.0%**, not 4.7%: January 13.6% → 2.3%, December 28.3% → 1.2%.

**Other consequences:**
- The restatement check flagged all 12 past months on the first run after the change: a rule change, made visible. The report owners would be told, as runbook A6 says.
- Synthetic results are unchanged: net sales £12,574.905. The manual line moves from service charges (£5,053.99 → £54.00) to manual adjustments (£4,999.99), and S16 (80,000 candles cancelled 5 minutes later) is the one reversed pair, so December's rate without it is 0.2%.
- "Sale invoices" now means sale documents with any revenue line (product, service, manual, discount). Counting only product and service lines would have dropped invoices holding just a manual charge, such as the synthetic £4,999.99 one, which a test caught.
- *Addressed by ADR 0017:* staging now works in chunks (1.25 GB → 641 MB for this file, output byte-identical).
- **Not changed:** Python staging builds every row of a file in memory (2.1 GB for 541,909 rows). That's fine on this machine and within the 8 GB target. A much larger file would need staging in chunks, or the source splitting deliveries (one file per day or month is more realistic anyway).
- `fetch-uci` names a complete download `uci_online_retail_all.csv`, and the report writes "no description" instead of "None".
