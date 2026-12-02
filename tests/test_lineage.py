"""Milestone 10: generated lineage."""

import re

import pytest

from pipeline_helpers import CONTRACTS, ROOT
from retail_warehouse.__main__ import main
from retail_warehouse.lineage import build_graph, check_trace, consumers


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    out = tmp_path_factory.mktemp("lineage") / "lineage.md"
    assert main(["lineage", "--out", str(out)]) == 0
    return out.read_text(encoding="utf-8")


def _without_date(text: str) -> str:
    return re.sub(r" on \d{4}-\d{2}-\d{2}", "", text)


def test_committed_lineage_is_up_to_date(generated):
    committed = (ROOT / "docs" / "lineage.md").read_text(encoding="utf-8")
    assert _without_date(committed) == _without_date(generated), "run: python -m retail_warehouse lineage --out docs/lineage.md"


def test_every_model_and_consumer_appears(generated):
    for model in (ROOT / "dbt" / "models").rglob("*.sql"):
        assert f'["{model.stem}"]' in generated, model.stem
    for sql in (ROOT / "sql").glob("*.sql"):
        assert f"sql/{sql.name}" in generated
    assert '[("stock_code_reference")]' in generated and "stock_code_reference --> dim_product" in generated


def test_net_sales_trace_detects_a_renamed_column():
    models = {"stg_sales_lines": {"columns": {"line_amount": {}, "invoice_type": {}, "stock_code": {}}},
              "fct_sales_lines": {"columns": {}}, "mart_sales_monthly": {"columns": {"net_sales_exact": {}}}}
    problems = check_trace(models, CONTRACTS)
    assert "mart_sales_monthly.net_sales_gbp" in problems
    assert "fct_sales_lines.product_sales_amount" in problems
    assert not any(p.startswith(("online_retail_raw", "sales_line_staging", "stg_sales_lines")) for p in problems)


def test_a_consumer_reading_an_unknown_table_is_an_error():
    manifest = {"nodes": {}, "sources": {}}
    with pytest.raises(ValueError, match="mart_gone"):
        build_graph(manifest, {"sql/x.sql": {"mart_gone"}})


def test_consumers_are_found_in_report_and_sql():
    found = consumers(ROOT / "src" / "retail_warehouse" / "report.py", ROOT / "sql")
    assert "mart_sales_monthly" in found["report.py"]
    assert found["sql/05_days_without_sales.sql"] == {"mart_sales_daily"}
