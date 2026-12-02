"""Reconciliation: follow every sales record from raw files to the marts.

Each step's rows and money must equal the previous step's, minus differences
that have a NAME (rejected, superseded, withheld). Anything unexplained is a
failed check. The steps are computed from the stored files and tables
themselves, not from logs, so a stale or partial build shows up:

    raw records (manifest)            every data row of every accepted sales file
      − rejected in staging           reasons in rejected_lines
    = staged accepted                 data/staging/sales_lines
      − awaiting backfill             rows in months recorded as pending backfill
      − superseded                    an older version of an invoice a newer file re-sent
      − withheld                      invoices whose every version had a rejected line (ADR 0008)
      (− lost                         anything else: a failed check)
    = current layer                   data/current/sales_lines  (and = a full rebuild)
    = warehouse fact                  fct_sales_lines           (else: dbt build is stale)
    = marts                           exact totals              (net sales definition)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from retail_warehouse.current import RefreshState, current_lines_sql, verify_current
from retail_warehouse.ingest import Manifest
from retail_warehouse.stage import SALES_RAW_CONTRACT
from retail_warehouse.staging_store import _sql_path, rejected_lines_sql, sales_lines_sql


@dataclass
class Step:
    name: str
    rows: int | None
    amount: Decimal | None
    note: str = ""


@dataclass
class Check:
    name: str
    ok: bool
    detail: str


@dataclass
class Reconciliation:
    steps: list[Step] = field(default_factory=list)
    checks: list[Check] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)  # true but worth knowing (pending backfill...)
    # found ONLY by reconciliation and needing someone's action; the runner
    # turns these into run notices (needs attention)
    alerts: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.checks.append(Check(name, ok, detail))


# Net sales outside dbt (reconciliation, the report). The dbt macro
# net_sales() is the definition; a test fails if these columns differ from
# the macro's, or from sql/04's (a copy was missed twice, ADR 0015/0016).
NET_SALES_COLUMNS = (
    "product_sales_amount", "service_charge_amount", "manual_adjustment_amount", "discount_amount",
    "cancellation_amount",
)


def net_sales_sql(alias: str = "") -> str:
    prefix = f"{alias}." if alias else ""
    return "(" + " + ".join(prefix + c for c in NET_SALES_COLUMNS) + ")"


UNCLASSIFIED_MATERIALITY = Decimal("0.01")  # unclassified lines above 1% of net sales fail the run (ADR 0015)


def reconcile(raw_root: Path, staging_root: Path, current_root: Path, warehouse_path: Path) -> Reconciliation:
    rec = Reconciliation()
    files = [
        r for r in Manifest(raw_root / "manifest.jsonl").records()
        if r["status"] == "accepted" and r["contract"] == SALES_RAW_CONTRACT
    ]
    raw_rows = sum(r["row_count"] for r in files)
    rec.steps.append(Step("raw records", raw_rows, None, f"{len(files)} accepted sales file(s)"))
    # Every total can reconcile and still mean nothing: invented rows mixed
    # with real ones. Block publishing (Milestone 9 review: reconciling
    # numbers don't prove an output is safe to publish).
    kinds: dict[bool, set[str]] = {}
    for r in files:
        kinds.setdefault(bool(r.get("source_synthetic")), set()).add(r["source_name"])
    rec.check(
        "sales rows all synthetic or all real", len(kinds) <= 1,
        "one kind: " + ("synthetic" if True in kinds else "real" if kinds else "no files") if len(kinds) <= 1
        else f"synthetic ({', '.join(sorted(kinds[True]))}) and real ({', '.join(sorted(kinds[False]))}) sales are "
             "mixed: the totals mean nothing (use separate data folders; see runbook A8)",
    )

    con = duckdb.connect()  # in-memory; reads files directly
    try:
        con.execute("SET TimeZone = 'UTC'")
        has_rejects = any((staging_root / "rejected_lines").glob("*.parquet"))
        staged = dict(
            (sha, (n, amount)) for sha, n, amount in con.execute(
                f"SELECT source_file_sha256, count(*), sum(line_amount) FROM {sales_lines_sql(staging_root)} GROUP BY 1"
            ).fetchall()
        )
        rejected = dict(
            con.execute(
                f"SELECT source_file_sha256, count(*) FROM {rejected_lines_sql(staging_root)} GROUP BY 1"
            ).fetchall()
        ) if has_rejects else {}

        # Per file: every raw record is either accepted or rejected, exactly once.
        unbalanced = [
            f"{r['original_filename']} ({r['row_count']} raw, "
            f"{staged.get(r['sha256'], (0, 0))[0]} + {rejected.get(r['sha256'], 0)} staged)"
            for r in files
            if staged.get(r["sha256"], (0, 0))[0] + rejected.get(r["sha256"], 0) != r["row_count"]
        ]
        rejected_rows = sum(rejected.values())
        staged_rows = sum(n for n, _ in staged.values())
        staged_amount = sum((a for _, a in staged.values()), Decimal(0))
        rec.steps.append(Step("  − rejected in staging", rejected_rows, None, "kept in rejected_lines with reasons"))
        rec.steps.append(Step("= staged accepted", staged_rows, staged_amount))
        rec.check(
            "raw = staged accepted + rejected (per file)", not unbalanced,
            "every raw record staged exactly once" if not unbalanced
            else "not staged or partly staged: " + "; ".join(unbalanced) + " (run `stage`)",
        )

        # Staged rows missing from current, each with a NAMED reason computed
        # on its own terms, never as "whatever is left over" (a remainder would
        # absorb a lost partition; found by the Milestone 10 drills):
        #   awaiting backfill  its month is recorded as pending backfill
        #   superseded         current holds another version of the invoice
        #   withheld           every version of the invoice had a rejected line
        #   lost               none of the above: unexplained
        state = RefreshState.load(current_root)
        pending_months = sorted(state.pending_backfill) if state else []
        con.execute(f"CREATE TEMP VIEW staged AS SELECT * FROM {sales_lines_sql(staging_root)}")
        con.execute(f"CREATE TEMP VIEW cur AS SELECT * FROM {current_lines_sql(current_root)}")
        con.execute(
            f"CREATE TEMP VIEW rejected_invoices AS SELECT DISTINCT split_part(line_key, '|', 1) AS invoice_no, "
            f"source_file_sha256 FROM {rejected_lines_sql(staging_root)}" if has_rejects else
            "CREATE TEMP VIEW rejected_invoices AS SELECT NULL::VARCHAR AS invoice_no, "
            "NULL::VARCHAR AS source_file_sha256 WHERE false"
        )
        con.execute(
            "CREATE TEMP VIEW withheld_invoices AS "
            "SELECT s.invoice_no FROM (SELECT DISTINCT invoice_no, source_file_sha256 FROM staged) s "
            "LEFT JOIN rejected_invoices r USING (invoice_no, source_file_sha256) "
            "GROUP BY s.invoice_no HAVING bool_and(r.invoice_no IS NOT NULL)"
        )
        rows = con.execute(
            """
            WITH missing AS (
                SELECT s.* FROM staged s ANTI JOIN cur c USING (source_row_id)
            ), classified AS (
                SELECT line_amount, CASE
                    WHEN list_contains($pending, invoice_month) THEN 'awaiting backfill'
                    WHEN invoice_no IN (SELECT invoice_no FROM cur) THEN 'superseded'
                    WHEN invoice_no IN (SELECT invoice_no FROM withheld_invoices) THEN 'withheld'
                    ELSE 'lost' END AS reason
                FROM missing
            )
            SELECT reason, count(*), sum(line_amount) FROM classified GROUP BY reason
            """,
            {"pending": pending_months},
        ).fetchall()
        missing = {reason: (n, amount) for reason, n, amount in rows}
        orphans = con.execute("SELECT count(*) FROM cur ANTI JOIN staged USING (source_row_id)").fetchone()[0]
        current_rows, current_amount = con.execute("SELECT count(*), coalesce(sum(line_amount), 0) FROM cur").fetchone()
        notes = {
            "awaiting backfill": "newer rows in pending-backfill months",
            "superseded": "other versions of invoices current holds (older, or newer but incomplete)",
            "withheld": "invoices with no valid version",
            "lost": "UNEXPLAINED: staged but missing from current",
        }
        for reason, note in notes.items():
            if reason in ("superseded", "withheld") or reason in missing:
                n, amount = missing.get(reason, (0, Decimal(0)))
                rec.steps.append(Step(f"  − {reason}", n, amount, note))
        rec.steps.append(Step("= current layer", current_rows, current_amount))
        lost_n, lost_amount = missing.get("lost", (0, Decimal(0)))
        explained_n = sum(n for n, _ in missing.values())
        explained_amount = sum((a for _, a in missing.values()), Decimal(0))
        balanced = staged_rows - explained_n == current_rows and staged_amount - explained_amount == current_amount
        rec.check(
            "staged − named differences = current",
            orphans == 0 and lost_n == 0 and balanced,
            f"{orphans} current row(s) not found in staging" if orphans
            else f"{lost_n} staged row(s) (£{lost_amount}) missing from current for no recorded reason "
                 "(see `verify-current`; recover with `refresh-current --full`)" if lost_n
            else "explained exactly",
        )
    finally:
        con.close()

    diffs = verify_current(staging_root, current_root, raw_root)
    # A month recorded as pending backfill is a KNOWN, named difference
    # (ADR 0008): explained, so it doesn't fail the check; it stays a notice.
    # Any other month that differs is unexplained.
    pending = set(state.pending_backfill) if state else set()
    differing = [d["invoice_month"] for d in diffs]
    unexplained = [m for m in differing if m not in pending]
    rec.check(
        "current = full rebuild from staging", not unexplained,
        "identical" if not diffs
        else f"differs only in pending-backfill month(s) {', '.join(differing)}: explained" if not unexplained
        else "differs in " + ", ".join(unexplained) + " (not pending backfill; see `verify-current`)",
    )
    if state and state.pending_backfill:
        rec.notices.append("pending backfill: " + ", ".join(state.pending_backfill))
    if state and state.unresolved_corrections:
        rec.notices.append(
            "unresolved corrections: " + ", ".join(u["invoice_no"] for u in state.unresolved_corrections)
        )

    if not warehouse_path.exists():
        rec.check("warehouse fact = current", False, f"{warehouse_path} missing (run `dbt build`)")
        return rec
    wh = duckdb.connect(str(warehouse_path))  # same settings as dbt's connection (see ADR 0009)
    try:
        wh.execute("SET TimeZone = 'UTC'")
        fact_rows, fact_amount, fact_net = wh.execute(
            "SELECT count(*), coalesce(sum(line_amount), 0), "
            f"coalesce(sum({net_sales_sql()}), 0) "
            "FROM main_warehouse.fct_sales_lines"
        ).fetchone()
        mart_all, mart_net = wh.execute(
            "SELECT sum(all_lines_exact), sum(net_sales_exact) FROM main_marts.mart_sales_monthly"
        ).fetchone()
        excluded = wh.execute(
            "SELECT coalesce(sum(adjustment_amount + stock_adjustment_amount + fee_amount + gift_voucher_amount "
            "+ unclassified_amount), 0) FROM main_warehouse.fct_sales_lines"
        ).fetchone()[0]
        unclassified_lines, unclassified_amount, unclassified_codes = wh.execute(
            "SELECT count(*), coalesce(sum(unclassified_amount), 0), "
            "string_agg(DISTINCT p.stock_code, ', ' ORDER BY p.stock_code) "
            "FROM main_warehouse.fct_sales_lines f JOIN main_warehouse.dim_product p USING (product_key) "
            "WHERE f.line_category = 'unclassified'"
        ).fetchone()
    finally:
        wh.close()
    rec.steps.append(Step("= warehouse fact", fact_rows, fact_amount, "fct_sales_lines"))
    rec.check(
        "warehouse fact = current", (fact_rows, fact_amount) == (current_rows, current_amount),
        "in step" if (fact_rows, fact_amount) == (current_rows, current_amount)
        else f"fact {fact_rows} rows / {fact_amount} vs current {current_rows} / {current_amount}: "
             "the warehouse is stale (run `dbt build`)",
    )
    rec.steps.append(Step("= mart, all lines", None, mart_all, "mart_sales_monthly.all_lines_exact"))
    rec.steps.append(Step("  − excluded from net sales", None, excluded,
                          "bad debt, stock adjustments, fees, gift vouchers, unclassified"))
    rec.steps.append(Step("= mart net sales", None, mart_net, "product sales + service charges + cancellations"))
    rec.check(
        "marts = fact (exact totals)",
        mart_all == fact_amount and mart_net == fact_net and fact_amount - excluded == mart_net,
        "net sales and all-lines totals agree" if mart_all == fact_amount and mart_net == fact_net
        else f"mart all {mart_all} / net {mart_net} vs fact {fact_amount} / {fact_net}",
    )
    # Unclassified codes are kept OUT of net sales, so a small amount leaves
    # the headline right (needs attention); a material one means the headline
    # itself can't be trusted (fail). ADR 0015.
    limit = abs(mart_net or 0) * UNCLASSIFIED_MATERIALITY
    rec.check(
        "unclassified lines within materiality (1% of net sales)", abs(unclassified_amount) <= limit,
        "none" if not unclassified_lines
        else f"{unclassified_lines} line(s), £{unclassified_amount} ({unclassified_codes}); limit £{limit:.2f}"
             + ("" if abs(unclassified_amount) <= limit else ": classify them in dbt/seeds/stock_code_reference.csv"),
    )
    if unclassified_lines:
        rec.alerts.append(
            f"unclassified stock codes: {unclassified_codes} ({unclassified_lines} line(s), £{unclassified_amount}, "
            "kept out of net sales; see unclassified_stock_codes)"
        )
    return rec


def as_dict(rec: Reconciliation) -> dict[str, Any]:
    return {
        "ok": rec.ok,
        "steps": [s.__dict__ for s in rec.steps],
        "checks": [c.__dict__ for c in rec.checks],
        "notices": rec.notices,
        "alerts": rec.alerts,
    }


def format_reconciliation(rec: Reconciliation) -> str:
    lines = [f"{'step':30} {'rows':>6} {'amount (GBP)':>14}  note"]
    for s in rec.steps:
        rows = "" if s.rows is None else str(s.rows)
        amount = "" if s.amount is None else f"{s.amount:,.3f}"
        lines.append(f"{s.name:30} {rows:>6} {amount:>14}  {s.note}")
    lines.append("")
    for c in rec.checks:
        lines.append(f"{'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}")
    for n in rec.notices + rec.alerts:
        lines.append(f"NOTE  {n}")
    return "\n".join(lines)
