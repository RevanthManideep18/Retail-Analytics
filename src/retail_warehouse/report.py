"""A compact Markdown report built from the marts, with its own evidence.

Every number comes from the marts (definitions applied once, in dbt). The
report also carries the reconciliation and the data-quality facts a reader
needs to trust it. If reconciliation fails, the report is still written, but
starts with a warning and the command exits 1, so a scheduler won't publish it.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import duckdb

from retail_warehouse.current import RefreshState
from retail_warehouse.ingest import Manifest
from retail_warehouse.reconcile import Reconciliation, net_sales_sql, reconcile
from retail_warehouse.stage import SALES_RAW_CONTRACT


PENNY = Decimal("0.01")


def gbp(value: Decimal | int | None) -> str:
    """Format pounds, rounding half AWAY FROM ZERO like DuckDB's round().

    Python's own formatting (f"{x:.2f}") rounds a Decimal half to EVEN:
    12574.905 would print as 12,574.90 here but round to 12,574.91 in the
    marts, giving one report two answers. ROUND_HALF_UP on the absolute
    value is "half away from zero".
    """
    if value is None:
        return "–"
    amount = Decimal(value)
    rounded = abs(amount).quantize(PENNY, rounding=ROUND_HALF_UP)
    sign = "−" if amount < 0 and rounded != 0 else ""
    return f"{sign}£{rounded:,.2f}"


def pct(value: Decimal | None) -> str:
    return "–" if value is None else f"{Decimal(value) * 100:.1f}%"


def table(headers: list[str], rows: list[list[str]], right: set[int] | None = None) -> str:
    right = right or set()
    lines = ["| " + " | ".join(headers) + " |",
             "|" + "|".join("---:" if i in right else "---" for i in range(len(headers))) + "|"]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def source_banner(raw_root: Path) -> str:
    """Say where the sales rows came from, from the manifest (never assumed).

    Found by running real UCI data in Milestone 10: the banner said
    "Synthetic data" whatever the source. Real data needs its attribution
    (CC BY 4.0 requires it); a mix of both must be impossible to miss.
    """
    sources: dict[str, dict] = {}
    for r in Manifest(raw_root / "manifest.jsonl").records():
        if r["status"] == "accepted" and r["contract"] == SALES_RAW_CONTRACT:
            sources.setdefault(r["source_name"], r)
    real = [r for r in sources.values() if not r["source_synthetic"]]
    if not real:
        return ("> **Synthetic data.** Every row is invented for testing (invoice numbers 900001+). "
                "Not real business results.")
    lines = [f"> **Source:** {r['source_attribution']} License: {r['source_license']}." for r in real]
    if len(real) < len(sources):
        lines.insert(0, "> **WARNING: synthetic and real rows are mixed in this warehouse.** "
                        "Use separate data folders (see `fetch-uci`).")
    return "\n>\n".join(lines)


def build_report(
    raw_root: Path, staging_root: Path, current_root: Path, warehouse_path: Path
) -> tuple[str, Reconciliation]:
    rec = reconcile(raw_root, staging_root, current_root, warehouse_path)
    retracted = [r for r in Manifest(raw_root / "manifest.jsonl").records() if r["status"] == "retracted"]
    state = RefreshState.load(current_root)
    if not warehouse_path.exists():
        return "# Retail sales report\n\n**Not available:** the warehouse hasn't been built (`dbt build`).\n", rec

    con = duckdb.connect(str(warehouse_path))  # same settings as dbt's connection (ADR 0009)
    try:
        con.execute("SET TimeZone = 'UTC'")
        one = lambda sql: con.execute(sql).fetchone()  # noqa: E731
        many = lambda sql: con.execute(sql).fetchall()  # noqa: E731

        first_day, last_day = one(
            "SELECT min(invoice_ts_local)::date, max(invoice_ts_local)::date FROM main_warehouse.fct_sales_lines"
        )
        totals = one("""
            SELECT sum(product_sales_gbp), sum(service_charges_gbp), sum(manual_adjustments_gbp), sum(discounts_gbp),
                   sum(cancellations_gbp), sum(net_sales_gbp), sum(excluded_adjustments_gbp),
                   sum(net_sales_after_bad_debt_gbp), sum(sale_invoices), round(sum(net_sales_exact), 2),
                   -sum(cancellations_gbp) / nullif(sum(product_sales_gbp), 0),
                   sum(fees_gbp), sum(gift_vouchers_gbp), sum(unclassified_gbp)
            FROM main_marts.mart_sales_monthly""")
        reversed_orders = one("""
            SELECT count(*) FILTER (WHERE line_category = 'cancellation'),
                   coalesce(sum(product_sales_amount), 0),
                   coalesce(sum(cancellation_amount), 0)
            FROM main_warehouse.fct_sales_lines WHERE is_reversed_order""")
        customers = one("SELECT count(*), count(*) FILTER (WHERE has_moved_country), "
                        "count(*) FILTER (WHERE is_inferred) FROM main_marts.mart_customer_summary")
        months = many("""
            SELECT year_month, sale_invoices, customers, product_sales_gbp, service_charges_gbp,
                   cancellations_gbp, net_sales_gbp, cancellation_rate, cancellation_rate_excl_reversed
            FROM main_marts.mart_sales_monthly WHERE sale_invoices > 0 OR cancellation_invoices > 0
            ORDER BY year_month""")
        quiet = [m for (m,) in many(
            "SELECT year_month FROM main_marts.mart_sales_monthly "
            "WHERE sale_invoices = 0 AND cancellation_invoices = 0 ORDER BY 1")]
        products = many("""
            SELECT m.stock_code, m.description, sum(m.sold_quantity), sum(m.cancelled_quantity), sum(m.net_sales_gbp)
            FROM main_marts.mart_product_monthly m JOIN main_warehouse.dim_product p USING (product_key)
            WHERE p.line_type = 'product'
            GROUP BY ALL ORDER BY 5 DESC, 1 LIMIT 5""")
        # Every non-product code, with its line type: nothing is hidden.
        other_lines = many("""
            SELECT p.stock_code, p.description, p.line_type, sum(f.line_amount)
            FROM main_warehouse.fct_sales_lines f JOIN main_warehouse.dim_product p USING (product_key)
            WHERE p.line_type <> 'product' GROUP BY ALL HAVING sum(f.line_amount) <> 0
            ORDER BY abs(sum(f.line_amount)) DESC, 1""")
        unclassified = many("""
            SELECT stock_code, description, lines, amount_exact FROM main_warehouse.unclassified_stock_codes
            ORDER BY abs(amount_exact) DESC, stock_code""")
        top_customers = many("""
            SELECT customer_id, coalesce(current_country, 'unknown'), current_segment, sale_invoices, net_sales_gbp
            FROM main_marts.mart_customer_summary ORDER BY net_sales_gbp DESC, customer_id LIMIT 3""")
        rejects = many("""
            SELECT reason, count(*) FROM (SELECT unnest(reasons) AS reason FROM main_staging.stg_rejected_lines)
            GROUP BY 1 ORDER BY 2 DESC, 1""")
        rejected_lines = one("SELECT count(*) FROM main_staging.stg_rejected_lines")[0]
        no_customer = one(f"""
            SELECT count(*), sum({net_sales_sql()})
            FROM main_warehouse.fct_sales_lines WHERE customer_id IS NULL""")
        before_known = one(f"""
            SELECT count(*), count(DISTINCT f.customer_id),
                   sum({net_sales_sql("f")})
            FROM main_warehouse.fct_sales_lines f JOIN main_warehouse.dim_customer c USING (customer_key)
            WHERE c.is_not_yet_known""")
        feed_rejects = one("SELECT count(*) FROM main_staging.stg_customer_changes WHERE len(reject_reasons) > 0")[0]
        all_lines = one("SELECT count(*) FROM main_warehouse.fct_sales_lines")[0]
    finally:
        con.close()

    (product_sales, service, manual, discounts, cancellations, net, excluded, after_bad_debt, invoices, net_exact,
     rate, fees, vouchers, unclassified_total) = totals
    reversed_pairs, reversed_sales, reversed_cancellations = reversed_orders
    rate_excl = (-(cancellations - reversed_cancellations) / (product_sales - reversed_sales)
                 if product_sales and product_sales != reversed_sales else None)
    out: list[str] = ["# Retail sales report", ""]
    if not rec.ok:
        out += ["> **WARNING: reconciliation failed. Do not use these numbers.** "
                "See the reconciliation section.", ""]
    out += [source_banner(raw_root), ""]
    out += [
        f"Sales from **{first_day}** to **{last_day}** (UK business dates). "
        f"Generated {datetime.now(UTC):%Y-%m-%d %H:%M} UTC."
        + (f" Incremental watermark: {state.watermark_date}." if state else ""),
        "",
        "## Headline",
        "",
        table(["Measure", "Value"], [
            ["Product sales (gross)", gbp(product_sales)],
            ["+ Service charges (postage, carriage; net of refunds)", gbp(service)],
            ["+ Manual adjustments (M, S: entered by hand, charges and credits)", gbp(manual)],
            ["+ Discounts", gbp(discounts)],
            ["+ Cancellations (products)", gbp(cancellations)],
            ["**= Net sales** (revenue measure)", f"**{gbp(net)}**"],
            ["+ Bad-debt write-offs (credit losses, shown separately)", gbp(excluded)],
            ["**= Net sales after bad debt** (management measure)", f"**{gbp(after_bad_debt)}**"],
            ["*Not in net sales:* marketplace and bank fees (costs)", gbp(fees)],
            ["*Not in net sales:* gift vouchers (stored value)", gbp(vouchers)],
            ["*Not in net sales:* unclassified codes (see data quality)", gbp(unclassified_total)],
            ["Cancellation rate (product cancellations ÷ product sales)", pct(rate)],
            [f"Cancellation rate without orders reversed within the hour ({reversed_pairs} line pair(s), "
             f"{gbp(reversed_sales)})", pct(rate_excl)],
            ["Sale invoices", f"{invoices:,}"],
            ["Customers (moved country / inferred)", f"{customers[0]} ({customers[1]} / {customers[2]})"],
        ], right={1}),
        "",
    ]
    if net != net_exact:
        out += [f"Monthly figures are rounded separately; their sum ({gbp(net)}) differs from the "
                f"rounded exact total ({gbp(net_exact)}) by a rounding difference.", ""]
    out += [
        "## By month",
        "",
        table(["Month", "Invoices", "Customers", "Product sales", "Service", "Cancellations", "Net sales", "Cancelled",
               "Without reversed orders"],
              [[m, i, c, gbp(p), gbp(s), gbp(x), gbp(n), pct(r), pct(e)] for m, i, c, p, s, x, n, r, e in months],
              right={1, 2, 3, 4, 5, 6, 7, 8}),
        "",
    ]
    if quiet:
        out += [f"No sales in {len(quiet)} month(s): {', '.join(quiet)}.", ""]
    out += [
        "## Top products by net sales",
        "",
        table(["Code", "Description", "Units sold", "Units cancelled", "Net sales"],
              [[c, d, f"{s:,}", f"{x:,}", gbp(n)] for c, d, s, x, n in products], right={2, 3, 4}),
        "",
        "Lines that aren't products are listed separately, with their line type, so a manual entry or a fee "
        "can't top the product ranking: "
        + (", ".join(f"{c} ({d or 'no description'}, {t}) {gbp(v)}" for c, d, t, v in other_lines) or "none") + ".",
        "",
        "## Customers",
        "",
        table(["Customer", "Country now", "Segment now", "Invoices", "Net sales"],
              [[c, k, s, i, gbp(n)] for c, k, s, i, n in top_customers], right={3, 4}),
        "",
        "Country and segment are the customer's **current** values. For values at the time of each sale, "
        "see `sql/04_net_sales_by_segment_as_was_vs_as_is.sql`.",
        "",
        "## Data quality",
        "",
        table(["Check", "Result"], [
            ["Sales lines rejected in staging", f"{rejected_lines} ("
             + ", ".join(f"{r} {n}" for r, n in rejects) + ")" if rejects else "0"],
            ["Sales lines without a customer", f"{no_customer[0]} of {all_lines} ({gbp(no_customer[1])} net)"],
            ["Sales made before the customer was known", f"{before_known[0]} lines, {before_known[1]} customer(s) "
             f"({gbp(before_known[2])} net); attributes unknown" if before_known[0] else "0"],
            ["Customers buying but missing from the customer feed", str(customers[2])],
            ["Customer-feed rows rejected", str(feed_rejects)],
            ["Unresolved corrections", ", ".join(u["invoice_no"] for u in state.unresolved_corrections)
             if state and state.unresolved_corrections else "none"],
            ["Pending backfill", ", ".join(state.pending_backfill) if state and state.pending_backfill else "none"],
            ["Retracted ingestions (raw bytes kept, not used)", "; ".join(
                f"{x['original_filename']} ({x['retraction_reason']})" for x in retracted) or "none"],
            ["Unclassified stock codes (kept out of net sales)",
             "; ".join(f"{c} ({d or 'no description'}) {n} line(s) {gbp(a)}" for c, d, n, a in unclassified)
             + " — classify in dbt/seeds/stock_code_reference.csv" if unclassified else "none"],
        ]),
        "",
        "## Reconciliation",
        "",
        table(["Step", "Rows", "Amount", "Note"],
              [[s.name.strip().replace("−", "minus").replace("=", "equals"),
                "" if s.rows is None else f"{s.rows:,}",
                "" if s.amount is None else gbp(s.amount), s.note] for s in rec.steps],
              right={1, 2}),
        "",
        *[f"- {'✅' if c.ok else '❌'} {c.name}: {c.detail}" for c in rec.checks],
        *[f"- ℹ️ {n}" for n in rec.notices + rec.alerts],
        "",
        "## Definitions",
        "",
        "- **Net sales** = product sales + service charges (net of refunds) + discounts + product cancellations. "
        "It keeps a sale even if its debt is later written off: the write-off is a separate credit loss.",
        "- **Reversed orders**: a product sale and its exact mirror-image cancellation (same customer, code, "
        "quantity, price) within 60 minutes: an order undone, not a return. Both stay in the figures; the second "
        "cancellation rate leaves them out.",
        "- **Document type and line type** are separate: a C invoice makes a product line a cancellation and a "
        "service line a refund, and leaves a fee a fee. Fees, gift vouchers and unclassified codes are outside "
        "net sales (listed in the headline so nothing disappears).",
        "- **Net sales after bad debt** = net sales + bad-debt write-offs (negative). A management measure, "
        "derived from the same records, with the adjustment shown in the bridge above. Stock adjustments are "
        "in neither (inventory, zero value here).",
        "- **Cancellations** count on the date they happened, as negative amounts. The source doesn't link a "
        "cancellation to its original sale.",
        "- **Money** is kept exact (3 decimals) until the final total, which is rounded to pence once.",
        "- **Customers** are counted by customer ID: a customer who moved country is still one customer.",
        "- Each invoice appears in its **latest valid version** (corrections replace whole invoices).",
        "",
    ]
    return "\n".join(out), rec


def write_report(
    out_path: Path, raw_root: Path, staging_root: Path, current_root: Path, warehouse_path: Path
) -> Reconciliation:
    text, rec = build_report(raw_root, staging_root, current_root, warehouse_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(out_path)  # readers never see a half-written report
    return rec
