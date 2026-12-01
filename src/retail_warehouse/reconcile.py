"""Reconciliation: follow every sales record from raw files to the marts.

Each step's rows and money must equal the previous step's, minus differences
that have a NAME (rejected, superseded, withheld). Anything unexplained is a
failed check. The steps are computed from the stored files and tables
themselves, not from logs, so a stale or partial build shows up:

    raw records (manifest)            every data row of every accepted sales file
      − rejected in staging           reasons in rejected_lines
    = staged accepted                 data/staging/sales_lines
      − superseded                    an older version of an invoice a newer file re-sent
      − withheld                      invoices with no valid version (ADR 0008)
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

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.checks.append(Check(name, ok, detail))


def reconcile(raw_root: Path, staging_root: Path, current_root: Path, warehouse_path: Path) -> Reconciliation:
    rec = Reconciliation()
    files = [
        r for r in Manifest(raw_root / "manifest.jsonl").records()
        if r["status"] == "accepted" and r["contract"] == SALES_RAW_CONTRACT
    ]
    raw_rows = sum(r["row_count"] for r in files)
    rec.steps.append(Step("raw records", raw_rows, None, f"{len(files)} accepted sales file(s)"))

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

        # Staged rows missing from current, with the reason for each.
        con.execute(f"CREATE TEMP VIEW staged AS SELECT * FROM {sales_lines_sql(staging_root)}")
        con.execute(f"CREATE TEMP VIEW cur AS SELECT * FROM {current_lines_sql(current_root)}")
        (superseded_n, superseded_amt, withheld_n, withheld_amt, orphans) = con.execute(
            """
            WITH missing AS (
                SELECT s.* FROM staged s ANTI JOIN cur c USING (source_row_id)
            ), classified AS (
                SELECT m.line_amount,
                       EXISTS (SELECT 1 FROM cur c WHERE c.invoice_no = m.invoice_no) AS superseded
                FROM missing m
            )
            SELECT count(*) FILTER (WHERE superseded), coalesce(sum(line_amount) FILTER (WHERE superseded), 0),
                   count(*) FILTER (WHERE NOT superseded), coalesce(sum(line_amount) FILTER (WHERE NOT superseded), 0),
                   (SELECT count(*) FROM cur c ANTI JOIN staged s USING (source_row_id))
            FROM classified
            """
        ).fetchone()
        current_rows, current_amount = con.execute("SELECT count(*), coalesce(sum(line_amount), 0) FROM cur").fetchone()
        rec.steps.append(Step("  − superseded", superseded_n, superseded_amt, "older versions of re-sent invoices"))
        rec.steps.append(Step("  − withheld", withheld_n, withheld_amt, "invoices with no valid version"))
        rec.steps.append(Step("= current layer", current_rows, current_amount))
        rec.check(
            "staged − superseded − withheld = current",
            orphans == 0 and staged_rows - superseded_n - withheld_n == current_rows
            and staged_amount - superseded_amt - withheld_amt == current_amount,
            "explained exactly" if orphans == 0 else f"{orphans} current row(s) not found in staging",
        )
    finally:
        con.close()

    diffs = verify_current(staging_root, current_root, raw_root)
    state = RefreshState.load(current_root)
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
            "coalesce(sum(product_sales_amount + service_charge_amount + cancellation_amount), 0) "
            "FROM main_warehouse.fct_sales_lines"
        ).fetchone()
        mart_all, mart_net = wh.execute(
            "SELECT sum(all_lines_exact), sum(net_sales_exact) FROM main_marts.mart_sales_monthly"
        ).fetchone()
        excluded = wh.execute(
            "SELECT coalesce(sum(adjustment_amount + stock_adjustment_amount), 0) FROM main_warehouse.fct_sales_lines"
        ).fetchone()[0]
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
    rec.steps.append(Step("  − excluded from net sales", None, excluded, "bad-debt and stock adjustments"))
    rec.steps.append(Step("= mart net sales", None, mart_net, "product sales + service charges + cancellations"))
    rec.check(
        "marts = fact (exact totals)",
        mart_all == fact_amount and mart_net == fact_net and fact_amount - excluded == mart_net,
        "net sales and all-lines totals agree" if mart_all == fact_amount and mart_net == fact_net
        else f"mart all {mart_all} / net {mart_net} vs fact {fact_amount} / {fact_net}",
    )
    return rec


def as_dict(rec: Reconciliation) -> dict[str, Any]:
    return {
        "ok": rec.ok,
        "steps": [s.__dict__ for s in rec.steps],
        "checks": [c.__dict__ for c in rec.checks],
        "notices": rec.notices,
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
    for n in rec.notices:
        lines.append(f"NOTE  {n}")
    return "\n".join(lines)
