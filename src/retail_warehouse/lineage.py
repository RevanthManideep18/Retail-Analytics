"""Lineage: where every table comes from, and where net sales comes from.

    python -m retail_warehouse lineage [--out docs/lineage.md]

Generated, not hand-drawn, so it can't drift from the code:

- dbt's own manifest (`dbt parse`) gives sources, models and their `ref`s,
- the Python layers in front of dbt are fixed (inbox → raw → staging → current),
- consumers are found by scanning `report.py` and `sql/*.sql` for table names,
- the column trace for net sales is checked against the staging contract and
  the dbt models' declared columns: a renamed column fails `lineage`.
"""

from __future__ import annotations

import json
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

TABLE_RE = re.compile(r"\bmain_(staging|warehouse|marts)\.([a-z_]+)")

# Before dbt: Python stages and the files they write. (id, label, kind)
PYTHON_NODES = [
    ("inbox", "data/inbox/&lt;source&gt;/*.csv", "file"),
    ("raw", "raw layer<br/>content-addressed files + manifest.jsonl", "file"),
    ("staging_sales", "staging.sales_lines<br/>Parquet by invoice_month", "file"),
    ("staging_rejected", "staging.rejected_lines<br/>Parquet", "file"),
    ("current_sales", "current.sales_lines<br/>latest valid version per invoice", "file"),
]
PYTHON_EDGES = [
    ("inbox", "raw", "ingest"),
    ("raw", "staging_sales", "stage"),
    ("raw", "staging_rejected", "stage"),
    ("staging_sales", "current_sales", "refresh-current"),
    ("staging_rejected", "current_sales", "refresh-current"),
]
# dbt source → the Python node that produces it.
SOURCE_PRODUCER = {
    "current.sales_lines": "current_sales",
    "staging.rejected_lines": "staging_rejected",
    "raw.manifest": "raw",
    "raw.customer_changes": "raw",
}


@dataclass(frozen=True)
class ColumnStep:
    layer: str
    obj: str          # contract name or dbt model name
    columns: tuple[str, ...]
    rule: str


# Net sales, from the source file to the report. Each step's columns are
# verified to exist (staging contract / dbt model columns).
NET_SALES_TRACE = [
    ColumnStep("raw file", "online_retail_raw", ("Quantity", "UnitPrice", "InvoiceNo", "StockCode"),
               "text, exactly as delivered"),
    ColumnStep("staging (Python)", "sales_line_staging",
               ("quantity", "unit_price", "line_amount", "invoice_type", "product_category"),
               "line_amount = quantity × unit_price as exact Decimal; C prefix → cancellation, A → adjustment; "
               "stock code → product / non_product"),
    ColumnStep("current (Python)", "sales_line_staging", ("line_amount",),
               "only lines of each invoice's latest valid version"),
    ColumnStep("dbt staging", "stg_sales_lines", ("line_amount", "invoice_type", "stock_code"),
               "typed view over current, contract enforced; invoice_type is the DOCUMENT type"),
    ColumnStep("reference", "stock_code_reference", ("stock_code", "match_type", "line_type", "reason"),
               "reviewed exceptions to the standard product code (seed, in git)"),
    ColumnStep("warehouse", "dim_product", ("line_type", "classified_by"),
               "the LINE type: reference first, else standard product shape, else unclassified"),
    ColumnStep("warehouse", "fct_sales_lines",
               ("line_type", "line_category", "product_sales_amount", "service_charge_amount", "discount_amount",
                "cancellation_amount", "adjustment_amount", "stock_adjustment_amount", "fee_amount",
                "gift_voucher_amount", "unclassified_amount", "manual_adjustment_amount", "is_reversed_order"),
               "category = document type × line type; each line's amount in exactly one column, 0 in the others"),
    ColumnStep("mart", "mart_sales_monthly", ("net_sales_exact", "net_sales_gbp"),
               "net_sales() macro: product sales + service charges + manual adjustments + discounts + product cancellations "
               "(bad debt, fees, gift vouchers, unclassified excluded); summed exactly, rounded to pence once"),
    ColumnStep("report", "reports/retail_report.md", ("net_sales_gbp",),
               "headline and monthly table; reconciliation re-checks it against the fact"),
]


def parse_manifest(project_dir: Path, run_dbt_parse) -> dict[str, Any]:
    """Run `dbt parse` into a temporary target and return the manifest."""
    with tempfile.TemporaryDirectory(prefix="rw_lineage_") as target:
        result = run_dbt_parse(Path(target))
        if not result.success:
            raise RuntimeError(f"dbt parse failed: {result.exception}")
        return json.loads((Path(target) / "manifest.json").read_text(encoding="utf-8"))


def consumers(report_py: Path, sql_dir: Path) -> dict[str, set[str]]:
    """Consumer label → dbt model names it reads."""
    found = {"report.py": {m.group(2) for m in TABLE_RE.finditer(report_py.read_text(encoding="utf-8"))}}
    for path in sorted(sql_dir.glob("*.sql")):
        found[f"sql/{path.name}"] = {m.group(2) for m in TABLE_RE.finditer(path.read_text(encoding="utf-8"))}
    return found


def build_graph(manifest: dict[str, Any], reads: dict[str, set[str]]) -> dict[str, Any]:
    models = {
        n["name"]: n for n in manifest["nodes"].values()
        if n["resource_type"] == "model" and n["package_name"] == "retail_warehouse"
    }
    sources = {f"{s['source_name']}.{s['name']}": s for s in manifest["sources"].values()}
    seeds = {
        n["name"]: n for n in manifest["nodes"].values()
        if n["resource_type"] == "seed" and n["package_name"] == "retail_warehouse"
    }
    by_id = {n["unique_id"]: n["name"] for n in models.values()}
    by_id |= {n["unique_id"]: n["name"] for n in seeds.values()}
    by_id |= {s["unique_id"]: name for name, s in sources.items()}
    tests: dict[str, int] = {}
    for n in manifest["nodes"].values():
        if n["resource_type"] in {"test", "unit_test"}:
            for dep in n["depends_on"]["nodes"]:
                if dep in by_id:
                    tests[by_id[dep]] = tests.get(by_id[dep], 0) + 1
    for n in manifest.get("unit_tests", {}).values():
        for dep in n["depends_on"]["nodes"]:
            if dep in by_id:
                tests[by_id[dep]] = tests.get(by_id[dep], 0) + 1

    edges = [(by_id[d], m["name"]) for m in models.values() for d in m["depends_on"]["nodes"] if d in by_id]
    unknown = {t for tables in reads.values() for t in tables} - set(models)
    if unknown:
        raise ValueError(f"consumers read tables dbt doesn't build: {sorted(unknown)}")
    return {"models": models, "sources": sources, "seeds": seeds, "edges": sorted(set(edges)), "tests": tests,
            "reads": reads}


def check_trace(models: dict[str, Any], contracts: Path) -> list[str]:
    """Columns in NET_SALES_TRACE that don't exist where the trace says. Empty = OK."""
    problems = []
    raw = json.loads((contracts / "online_retail_raw.v1.json").read_text(encoding="utf-8"))
    raw_cols = {c["name"] if isinstance(c, dict) else c for c in raw.get("columns", raw.get("header", []))}
    staging = json.loads((contracts / "sales_line_staging.v1.json").read_text(encoding="utf-8"))
    staging_cols = {c["name"] for c in staging["columns"]}
    for step in NET_SALES_TRACE:
        if step.obj == "online_retail_raw":
            known = raw_cols
        elif step.obj == "sales_line_staging":
            known = staging_cols
        elif step.obj in models:
            known = set(models[step.obj]["columns"])
        elif step.obj == "stock_code_reference":
            seed = contracts.parent / "dbt" / "seeds" / "stock_code_reference.csv"
            known = set(seed.read_text(encoding="utf-8").splitlines()[0].split(","))
        else:
            continue  # the report: checked by its own tests
        problems += [f"{step.obj}.{c}" for c in step.columns if c not in known]
    return problems


def _id(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_]", "_", name)


def to_markdown(graph: dict[str, Any], when: str) -> str:
    models, sources, tests = graph["models"], graph["sources"], graph["tests"]
    layer_of = {"main_staging": "dbt staging (views)", "main_warehouse": "warehouse (tables)",
                "main_marts": "marts (tables)"}
    lines = [
        "# Lineage",
        "",
        f"Generated by `python -m retail_warehouse lineage --out docs/lineage.md` on {when}, from dbt's manifest, "
        "the fixed Python stages, and the table names found in `report.py` and `sql/`. Don't edit by hand.",
        "",
        "## Tables",
        "",
        "```mermaid",
        "flowchart LR",
    ]
    for node_id, label, _ in PYTHON_NODES:
        lines.append(f'    {node_id}[/"{label}"/]')
    for a, b, label in PYTHON_EDGES:
        lines.append(f"    {a} -->|{label}| {b}")
    lines.append('    subgraph dbt["dbt (one candidate database per run)"]')
    if graph.get("seeds"):
        lines.append('        subgraph main_reference["reference (seeds: reviewed decisions, in git)"]')
        for name in sorted(graph["seeds"]):
            lines.append(f'            {_id(name)}[("{name}")]')
        lines.append("        end")
    for schema in ("main_staging", "main_warehouse", "main_marts"):
        lines.append(f'        subgraph {schema}["{layer_of[schema]}"]')
        for name, m in sorted(models.items()):
            if m["schema"] == schema:
                lines.append(f'            {_id(name)}["{name}"]')
        lines.append("        end")
    lines.append("    end")
    # A dbt source reads a Python layer's files in place (dotted: nothing copied).
    for producer, model in sorted({(SOURCE_PRODUCER.get(s, "raw"), m) for s, m in graph["edges"] if s in sources}):
        lines.append(f"    {producer} -.-> {_id(model)}")
    for a, b in graph["edges"]:
        if a in models or a in graph.get("seeds", {}):
            lines.append(f"    {_id(a)} --> {_id(b)}")
    for consumer, tables in graph["reads"].items():
        cid = _id(consumer)
        lines.append(f'    {cid}(["{consumer}"])')
        for t in sorted(tables):
            lines.append(f"    {_id(t)} --> {cid}")
    lines += ["```", ""]

    # Sources feeding several models get one dotted edge per model.
    extra = [(s, m) for s, m in graph["edges"] if s in sources]
    if extra:
        lines += ["Sources (read in place, nothing copied):", "",
                  "| dbt source | Produced by | Read by |", "|---|---|---|"]
        for name in sorted(sources):
            readers = sorted(m for s, m in extra if s == name)
            lines.append(f"| `{name}` | `{SOURCE_PRODUCER.get(name, 'raw')}` | {', '.join(f'`{r}`' for r in readers) or 'none'} |")
        lines.append("")

    lines += ["## Models", "", "| Model | Layer | Built as | Reads | Read by | Tests |", "|---|---|---|---|---|---:|"]
    downstream: dict[str, list[str]] = {}
    for a, b in graph["edges"]:
        downstream.setdefault(a, []).append(b)
    for consumer, tables in graph["reads"].items():
        for t in tables:
            downstream.setdefault(t, []).append(consumer)
    for name, m in sorted(models.items(), key=lambda kv: (list(layer_of).index(kv[1]["schema"]), kv[0])):
        ups = sorted(a for a, b in graph["edges"] if b == name)
        lines.append(
            f"| `{name}` | {layer_of[m['schema']]} | {m['config']['materialized']} | "
            f"{', '.join(f'`{u}`' for u in ups)} | {', '.join(f'`{d}`' for d in sorted(downstream.get(name, []))) or '—'} | "
            f"{tests.get(name, 0)} |"
        )
    lines += ["", "## Net sales, column by column", "",
              "Checked by `lineage`: every column named here exists in that contract or model.", "",
              "| Step | Object | Columns | Rule |", "|---|---|---|---|"]
    for s in NET_SALES_TRACE:
        lines.append(f"| {s.layer} | `{s.obj}` | {', '.join(f'`{c}`' for c in s.columns)} | {s.rule} |")
    lines.append("")
    lines += ["## If this changes, what breaks?", "",
              "Everything downstream of a table in the graph above. For example, a change to `stg_sales_lines` "
              f"reaches {len(_downstream_all('stg_sales_lines', downstream))} models and consumers: "
              + ", ".join(f"`{d}`" for d in sorted(_downstream_all("stg_sales_lines", downstream))) + ".", ""]
    return "\n".join(lines)


def _downstream_all(start: str, downstream: dict[str, list[str]]) -> set[str]:
    seen: set[str] = set()
    stack = [start]
    while stack:
        for nxt in downstream.get(stack.pop(), []):
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen
