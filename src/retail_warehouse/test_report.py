"""Test report: what is tested, how, and what isn't.

    .venv/bin/python -m pytest --junitxml=reports/pytest.xml
    python -m retail_warehouse test-report [--junit reports/pytest.xml] [--out docs/test_report.md]

Two kinds of tests, reported together:

- **pytest** (code): from the JUnit XML pytest writes, grouped by test file.
- **dbt data tests** (data): from the latest run's `run_results.json` and
  manifest, grouped by kind, with every warning and what it means.
"""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

# test file → what it covers (the milestone that introduced it)
AREAS = {
    "test_fixtures": "M1 · synthetic fixtures are deterministic and clearly fake",
    "test_ingest": "M1 · raw landing, manifest, repeated ingestion, schema versions",
    "test_stage": "M2 · contracts, typed parsing, reject reasons, time zones",
    "test_staging_store": "M3 · partitioned Parquet, idempotent rewrites",
    "test_current": "M4 · watermark, lookback, corrections, backfill",
    "test_dbt": "M5–7 · dbt contracts, tests, dimensional model, SCD2",
    "test_marts": "M8 · marts, reconciliation, SQL examples, report",
    "test_runner": "M9 · runner, retries, safe publish, schema checks, lock",
    "test_drills": "M10 · incident drills, rollback",
    "test_lineage": "M10 · generated lineage",
    "test_retract": "M10+ · retracting a raw ingestion",
    "test_test_report": "M10 · this report",
    "test_uci": "M10 · real-data conversion (offline, a handmade workbook), source banner",
}

# Warnings dbt is configured to raise on purpose, and why they are not errors.
EXPECTED_WARNINGS = {
    "not_null_stg_sales_lines_customer_id": "sales without a customer ID: kept, reported as 'unknown customer'",
    "stg_customer_changes_rows_are_valid": "rejected rows in the customer change feed (kept with reasons)",
    "dim_customer_has_no_inferred_customers": "a customer with sales but no change-feed record (inferred member)",
    "assert_no_sales_before_the_customer_is_known": "sales on a customer's 'not yet known' version",
}

KNOWN_GAPS = [
    "**Completeness at the source.** Every check compares data we received with itself; none can tell that the "
    "source left rows out (Milestone 8 review). Needs control totals from the source.",
    "**Real data.** Running the first 50,000 UCI rows is manual (`fetch-uci`, needs the network once); tests use "
    "synthetic fixtures and a handmade workbook. Real-data quirks are tested only as far as the fixtures imitate "
    "them. The UCI run found non-product lines on C invoices (AMAZONFEE), which no fixture had; they now have "
    "a crafted end-to-end test (ADR 0015), but the next real-data surprise will again come from real data.",
    "**Concurrency.** The lock is tested with a fake stale PID and a live lock in the same process, not two "
    "real processes racing; a reader holding the old file during publish is reasoned about, not tested.",
    "**Performance regressions.** `benchmark` measures but doesn't fail on a slowdown; there's no threshold.",
    "**The scheduler.** Nothing tests how `run` is called (cron, alerts on exit codes).",
    "**Four of the eight drills (D1, D2, D4, D7) run only via `drill`**, not in the default test suite, to keep "
    "the suite at a few minutes; D3, D5, D6 and D8 are in it.",
]


def read_junit(path: Path) -> list[dict[str, Any]]:
    root = ET.parse(path).getroot()
    cases = []
    for case in root.iter("testcase"):
        module = (case.get("classname") or "").split(".")[-1]
        status = "passed"
        for child in case:
            if child.tag in {"failure", "error"}:
                status = "failed"
            elif child.tag == "skipped":
                status = "skipped"
        cases.append({"module": module, "name": case.get("name", ""), "seconds": float(case.get("time", 0)),
                      "status": status})
    return cases


def latest_dbt_target(runs_root: Path) -> Path | None:
    found = sorted(runs_root.glob("run_*/dbt_target/run_results.json"))
    return found[-1].parent if found else None


def read_dbt(target: Path) -> dict[str, Any]:
    results = json.loads((target / "run_results.json").read_text(encoding="utf-8"))["results"]
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    nodes = manifest["nodes"] | manifest.get("unit_tests", {})
    kinds: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    warnings = []
    for r in results:
        uid = r["unique_id"]
        if not uid.startswith(("test.", "unit_test.")):
            continue
        node = nodes.get(uid, {})
        if uid.startswith("unit_test."):
            kind = "unit test (fixed input → expected output)"
        elif node.get("test_metadata"):
            kind = f"generic: {node['test_metadata']['name']}"
        else:
            kind = "singular (one SQL query)"
        kinds[kind] += 1
        statuses[r["status"]] += 1
        if r["status"] == "warn":
            name = node.get("name", uid.split(".")[-2] if uid.count(".") > 2 else uid)
            warnings.append({"name": name, "message": r.get("message", ""),
                             "why": EXPECTED_WARNINGS.get(name, "NOT EXPECTED: investigate")})
    models = sum(1 for r in results if r["unique_id"].startswith("model."))
    return {"kinds": kinds, "statuses": statuses, "warnings": warnings, "models": models,
            "run": target.parent.name}


def to_markdown(cases: list[dict[str, Any]], dbt: dict[str, Any] | None, when: str) -> str:
    statuses = Counter(c["status"] for c in cases)
    total_seconds = sum(c["seconds"] for c in cases)
    by_module: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in cases:
        by_module[c["module"]].append(c)
    out = [
        "# Test report",
        "",
        f"Generated by `python -m retail_warehouse test-report --out docs/test_report.md` on {when}, from "
        "`pytest --junitxml=reports/pytest.xml` and the latest run's dbt results. All tests run offline.",
        "",
        "## Summary",
        "",
        "| | Count | Result |",
        "|---|---:|---|",
        f"| pytest (code) | {len(cases)} | {statuses['passed']} passed, {statuses['failed']} failed, "
        f"{statuses['skipped']} skipped, {total_seconds:.0f} s |",
    ]
    if dbt:
        s = dbt["statuses"]
        out.append(f"| dbt data tests (data, run `{dbt['run']}`) | {sum(s.values())} | "
                   f"{s.get('pass', 0)} pass, {s.get('warn', 0)} warn (expected), "
                   f"{s.get('fail', 0) + s.get('error', 0)} fail |")
    out += ["", "## pytest, by area", "", "| Test file | Covers | Tests | Failed | Seconds |", "|---|---|---:|---:|---:|"]
    for module in sorted(by_module, key=lambda m: list(AREAS).index(m) if m in AREAS else 99):
        group = by_module[module]
        out.append(f"| `{module}.py` | {AREAS.get(module, '')} | {len(group)} | "
                   f"{sum(c['status'] == 'failed' for c in group)} | {sum(c['seconds'] for c in group):.1f} |")
    out += ["", "Slowest tests (most build the pipeline and run dbt; the first test in a module also pays for the "
            "module's shared setup, e.g. D3 runs the four drills' sandboxes):", "",
            "| Test | Seconds |", "|---|---:|"]
    for c in sorted(cases, key=lambda c: -c["seconds"])[:8]:
        out.append(f"| `{c['module']}::{c['name']}` | {c['seconds']:.1f} |")
    failed = [c for c in cases if c["status"] == "failed"]
    if failed:
        out += ["", "**Failed:**", ""] + [f"- `{c['module']}::{c['name']}`" for c in failed]
    if dbt:
        out += ["", "## dbt data tests, by kind", "", "| Kind | Tests |", "|---|---:|"]
        for kind, n in sorted(dbt["kinds"].items(), key=lambda kv: -kv[1]):
            out.append(f"| {kind} | {n} |")
        out += ["", "Warnings (severity `warn`: reported, never block a publish):", "",
                "| Test | Result | Why it's a warning |", "|---|---|---|"]
        for w in dbt["warnings"]:
            out.append(f"| `{w['name']}` | {w['message']} | {w['why']} |")
    out += ["", "## Other checks that aren't tests", "",
            "- **Reconciliation** (`reconcile`, every run): raw → staged → current → fact → marts, every difference named.",
            "- **Schema check** (every run): breaking changes to public mart columns block publishing.",
            "- **Incident drills** (`drill`): 8 incidents, detected and recovered ([drill_results.md](drill_results.md)).",
            "- **Benchmark** (`benchmark`): incremental and full refresh give identical rows ([benchmark.md](benchmark.md)).",
            "", "## Known gaps", ""]
    out += [f"- {g}" for g in KNOWN_GAPS]
    out.append("")
    return "\n".join(out)
