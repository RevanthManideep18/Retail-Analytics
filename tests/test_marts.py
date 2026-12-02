"""Milestone 8: marts, reconciliation, SQL examples and the report."""

from decimal import Decimal
from pathlib import Path

import pytest

from pipeline_helpers import ROOT, build_pipeline, dbt, land_sales, warehouse, warehouse_path
from retail_warehouse import fixtures
from retail_warehouse.__main__ import main
from retail_warehouse.current import refresh_current
from retail_warehouse.ingest import ingest_file
from retail_warehouse.reconcile import reconcile
from retail_warehouse.report import build_report, gbp

SQL_EXAMPLES = sorted((ROOT / "sql").glob("*.sql"))


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    base = build_pipeline(tmp_path_factory.mktemp("marts"))
    assert dbt(base, ["build"]).success
    return base


def run_reconcile(base: Path):
    return reconcile(base / "raw", base / "staging", base / "current", warehouse_path(base))


def test_monthly_mart_has_every_month_and_one_net_sales_definition(built):
    con = warehouse(built)
    try:
        months = con.execute(
            "SELECT year_month, sale_invoices, net_sales_gbp, cancellation_rate "
            "FROM main_marts.mart_sales_monthly ORDER BY 1"
        ).fetchall()
        customers, keys = con.execute(
            "SELECT (SELECT count(*) FROM main_marts.mart_customer_summary), "
            "(SELECT count(DISTINCT customer_key) FROM main_warehouse.fct_sales_lines WHERE customer_id IS NOT NULL)"
        ).fetchone()
    finally:
        con.close()
    by_month = {m: (i, n, r) for m, i, n, r in months}
    assert len(months) == 12  # 2010-12 .. 2011-11, including 7 months without sales
    assert by_month["2010-12"] == (45, Decimal("9898.91"), Decimal("0.9335"))
    assert by_month["2011-02"] == (0, Decimal("0.00"), None)  # zero, not missing; rate unknown, not 0%
    # Customers are counted by ID: keys would overcount people who moved.
    assert (customers, keys) == (12, 17)


def test_reconciliation_explains_every_row(built):
    rec = run_reconcile(built)
    assert rec.ok, [c for c in rec.checks if not c.ok]
    steps = {s.name.strip(): s for s in rec.steps}
    assert steps["raw records"].rows == 200
    assert steps["− rejected in staging"].rows == 14
    assert steps["= staged accepted"].rows == 186
    assert steps["− superseded"].rows == 4  # 900001's three old lines + 900602's old line
    assert steps["= current layer"].rows == 182
    assert steps["= warehouse fact"].amount == steps["= current layer"].amount
    assert steps["= mart net sales"].amount == Decimal("12574.905")


def test_reconciliation_catches_a_warehouse_that_was_not_rebuilt(tmp_path):
    base = build_pipeline(tmp_path)
    assert dbt(base, ["build"]).success
    # New sales arrive and reach the current layer, but nobody re-runs dbt.
    land_sales(base, _write_rows(tmp_path / "in" / "late.csv", [
        ["900701", "90002", "SYNTHETIC WHITE TEA CUP", "10", "2011-11-20 10:00:00", "1.25", "90002", "United Kingdom"],
    ]))
    refresh_current(base / "staging", base / "current", base / "raw")

    rec = run_reconcile(base)
    failed = {c.name: c.detail for c in rec.checks if not c.ok}
    assert set(failed) == {"warehouse fact = current"}
    assert "stale" in failed["warehouse fact = current"]

    text, _ = build_report(base / "raw", base / "staging", base / "current", warehouse_path(base))
    assert "WARNING: reconciliation failed" in text

    assert dbt(base, ["build"]).success  # the fix
    assert run_reconcile(base).ok


def test_reconciliation_catches_a_file_that_was_never_staged(tmp_path):
    base = build_pipeline(tmp_path)
    assert dbt(base, ["build"]).success
    path = _write_rows(tmp_path / "in" / "unstaged.csv", [
        ["900702", "90003", "SYNTHETIC JUMBO BAG SPOTS", "2", "2011-11-21 10:00:00", "1.95", "90003", "France"],
    ])
    ingest_file(path, "online_retail_synthetic", base / "raw", ROOT / "contracts")  # landed, not staged

    failed = {c.name: c.detail for c in run_reconcile(base).checks if not c.ok}
    assert set(failed) == {"raw = staged accepted + rejected (per file)"}
    assert "unstaged.csv" in failed["raw = staged accepted + rejected (per file)"]


@pytest.mark.parametrize("path", SQL_EXAMPLES, ids=lambda p: p.name)
def test_every_sql_example_runs_and_returns_rows(built, path):
    con = warehouse(built)
    try:
        rows = con.sql(path.read_text()).fetchall()  # whole script; the last statement's result
    finally:
        con.close()
    assert rows, f"{path.name} returned no rows"


def test_sql_example_comments_have_no_semicolons():
    # Many SQL tools split scripts on ';' without understanding comments.
    for path in SQL_EXAMPLES:
        for line in path.read_text().splitlines():
            assert not (line.lstrip().startswith("--") and ";" in line), f"{path.name}: {line}"


def test_report_numbers_agree_with_each_other(built):
    text, rec = build_report(built / "raw", built / "staging", built / "current", warehouse_path(built))
    assert rec.ok
    assert "Synthetic data" in text
    # Headline and reconciliation round 12,574.905 the same way (half away from zero).
    assert text.count("£12,574.91") >= 2
    assert "£12,574.90" not in text
    assert "No sales in 7 month(s)" in text
    # The bad-debt bridge: net sales − write-off = net sales after bad debt.
    assert "−£1,500.00" in text and "£11,074.91" in text


def test_bad_debt_bridge_in_the_monthly_mart(built):
    con = warehouse(built)
    try:
        dec = con.execute(
            "SELECT net_sales_gbp, excluded_adjustments_gbp, net_sales_after_bad_debt_gbp "
            "FROM main_marts.mart_sales_monthly WHERE year_month = '2010-12'"
        ).fetchone()
    finally:
        con.close()
    assert dec == (Decimal("9898.91"), Decimal("-1500.00"), Decimal("8398.91"))


@pytest.mark.parametrize("value,expected", [
    (Decimal("12574.905"), "£12,574.91"),   # half away from zero, like DuckDB
    (Decimal("2.345"), "£2.35"),            # Python's f"{x:.2f}" would give 2.34 (half to even)
    (Decimal("-68010.95"), "−£68,010.95"),
    (Decimal("-0.004"), "£0.00"),           # no "negative zero"
    (None, "–"),
])
def test_gbp_rounds_like_the_warehouse(value, expected):
    assert gbp(value) == expected


def test_report_command_writes_the_file(built, tmp_path):
    out = tmp_path / "report.md"
    args = ["--raw-root", str(built / "raw"), "--staging-root", str(built / "staging"),
            "--current-root", str(built / "current"), "--warehouse-path", str(warehouse_path(built))]
    assert main(args + ["reconcile"]) == 0
    assert main(args + ["report", "--out", str(out)]) == 0
    assert out.read_text().startswith("# Retail sales report")


def _write_rows(path: Path, rows: list[list[str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([",".join(fixtures.HEADER)] + [",".join(r) for r in rows]) + "\n", encoding="utf-8")
    return path


def test_net_sales_has_one_definition():
    # The macro is the definition; reconciliation, the report and sql/04 each
    # need the same columns, and a copy was missed twice (ADR 0015, 0016).
    import re

    from retail_warehouse.reconcile import NET_SALES_COLUMNS
    macro = (ROOT / "dbt" / "macros" / "money.sql").read_text()
    body = macro[macro.index("{% macro net_sales(") : macro.index("{%- endmacro %}")]
    assert set(re.findall(r"\}\}(\w+_amount)", body)) == set(NET_SALES_COLUMNS)
    example = (ROOT / "sql" / "04_net_sales_by_segment_as_was_vs_as_is.sql").read_text()
    line = example[example.index("SELECT *,") : example.index("AS net_sales")]
    assert set(re.findall(r"\w+_amount", line)) == set(NET_SALES_COLUMNS)
