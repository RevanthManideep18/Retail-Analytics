"""Incident drills: break a COPY of the pipeline on purpose, then recover.

    python -m retail_warehouse drill [--only D5] [--out docs/drill_results.md]

Each drill starts from a fresh sandbox (the initial files, run once) in a
temporary folder. Real data is never touched. A drill:

1. **injects** one incident (a file, a deleted folder, a crashed run...),
2. checks it was **detected**: the run's status, the stage that stopped,
   the notice or reconciliation check that names the problem,
3. applies the **recovery** from docs/runbook.md (same section ID),
4. checks the pipeline is **healthy again**: a successful run, reconciliation
   passing, and the expected net sales published.

A drill passes only if both detection and recovery behaved as the runbook
says. Every incident here is synthetic.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import duckdb

from retail_warehouse import fixtures
from retail_warehouse.current import RefreshState, refresh_current
from retail_warehouse.reconcile import reconcile
from retail_warehouse.runner import Paths, RunRecord, Runner, rollback

SALES = "online_retail_synthetic"
CHANGES = "customer_changes_synthetic"
HEADER = ",".join(fixtures.HEADER)


@dataclass
class DrillResult:
    id: str
    title: str
    injected: str
    detected: bool
    detection: str
    recovery: str
    recovered: bool
    outcome: str
    seconds: float

    @property
    def passed(self) -> bool:
        return self.detected and self.recovered


class Sandbox:
    """One throwaway copy of the whole pipeline."""

    def __init__(self, base: Path, contracts: Path, fixture_dir: Path):
        self.base, self.fixture_dir = base, fixture_dir
        self.paths = Paths(
            inbox=base / "inbox", raw=base / "raw", staging=base / "staging", current=base / "current",
            warehouse=base / "warehouse" / "retail.duckdb", runs=base / "runs", report=base / "report.md",
            contracts=contracts, staging_contract=contracts / "sales_line_staging.v1.json",
        )

    def drop(self, source: str, filename: str, content: bytes | None = None) -> None:
        folder = self.paths.inbox / source
        folder.mkdir(parents=True, exist_ok=True)
        if content is None:
            shutil.copy(self.fixture_dir / filename, folder / filename)
        else:
            (folder / filename).write_bytes(content)

    def run(self, **kwargs) -> RunRecord:
        return Runner(self.paths, backoff_seconds=0, sleep=lambda _: None, settle_seconds=0, **kwargs).run()

    def net_sales(self) -> Decimal:
        con = duckdb.connect(str(self.paths.warehouse), read_only=True)
        try:
            return con.execute("SELECT sum(net_sales_exact) FROM main_marts.mart_sales_monthly").fetchone()[0]
        finally:
            con.close()

    def reconciles(self) -> bool:
        p = self.paths
        return reconcile(p.raw, p.staging, p.current, p.warehouse).ok

    def fingerprint(self) -> bytes:
        return self.paths.warehouse.read_bytes()


def _failed_stage(record: RunRecord) -> str | None:
    return next((s.name for s in record.stages if s.status == "failed"), None)


def _error(record: RunRecord) -> str:
    return next((s.error for s in record.stages if s.status == "failed"), "") or ""


def _healthy(sb: Sandbox, record: RunRecord, expected: Decimal | None = None) -> tuple[bool, str]:
    net = sb.net_sales()
    ok = record.status == "succeeded" and sb.reconciles() and (expected is None or net == expected)
    return ok, f"run {record.status}, reconciliation {'passes' if sb.reconciles() else 'FAILS'}, net sales £{net}"


# ── the drills ──────────────────────────────────────────────────────────────
# Each returns (injected, detected, detection, recovery, recovered, outcome).

def d1_redelivered_file(sb: Sandbox, baseline: Decimal):
    sb.drop(SALES, "online_retail_synthetic_v1_RESENT.csv",
            (sb.fixture_dir / "online_retail_synthetic_v1.csv").read_bytes())
    record = sb.run()
    ingest = next(s for s in record.stages if s.name == "ingest").metrics
    detected = ingest.get("duplicate_ingestion") == 1
    ok, outcome = _healthy(sb, record, baseline)
    return ("the first day's file again, under a new name", detected,
            f"ingest: duplicate_ingestion={ingest.get('duplicate_ingestion')} (same SHA-256 as a stored file)",
            "none needed: the bytes are stored once and staged once", ok, outcome)


def d2_unknown_layout(sb: Sandbox, baseline: Decimal):
    good = (sb.fixture_dir / fixtures.delivery_filename("01")).read_bytes()
    renamed = good.replace(b"UnitPrice", b"Price", 1)
    sb.drop(SALES, "delivery_01_renamed.csv", renamed)
    first = sb.run()
    detected = (first.status == "needs_attention"
                and any("rejected_schema" in n for n in first.notices)
                and sb.net_sales() == baseline)
    sb.drop(SALES, fixtures.delivery_filename("01"), good)  # the source re-sends the agreed layout
    second = sb.run()
    ok, outcome = _healthy(sb, second)
    return ("delivery 01 with column UnitPrice renamed to Price", detected,
            f"run {first.status} (exit {first.exit_code}): file kept in raw as rejected_schema, "
            "logged in schema_changes.jsonl, nothing published from it",
            "ask the source; it re-sends in the agreed layout (or add a contract v2)", ok and sb.net_sales() != baseline,
            outcome)


def d3_mistyped_year(sb: Sandbox, baseline: Decimal):
    before = RefreshState.load(sb.paths.current).watermark_date
    sb.drop(SALES, "typo_year.csv", (
        HEADER + "\n950001,90001,SYNTHETIC RED HEART LANTERN,1,2031-01-15 10:00:00,2.55,90001,United Kingdom\n"
    ).encode())
    first = sb.run()
    after = RefreshState.load(sb.paths.current).watermark_date
    con = duckdb.connect()
    try:
        reasons = con.execute(
            f"SELECT list_distinct(flatten(list(reasons))) FROM read_parquet('{sb.paths.staging}/rejected_lines/*.parquet') "
            "WHERE line_key LIKE '950001|%'"
        ).fetchone()[0]
    finally:
        con.close()
    detected = reasons == ["invoice_after_file_received"] and after == before
    sb.drop(SALES, fixtures.delivery_filename("01"))  # the next normal delivery
    second = sb.run()
    ok, outcome = _healthy(sb, second)
    return ("one sale dated 2031-01-15 (year typo)", detected,
            f"staging rejects it: {reasons}; watermark stays {after}",
            "nothing to repair; ask the source to correct the date. The next delivery publishes normally",
            ok and not second.notices, outcome + ("" if not second.notices else f"; notices {second.notices}"))


def d4_crashed_run(sb: Sandbox, baseline: Decimal):
    runs = sb.paths.runs
    (runs / ".lock").write_text(json.dumps({"pid": 999_999_999, "run_id": "run_crashed"}))
    leftover = sb.paths.candidate("run_crashed")
    leftover.parent.mkdir(parents=True, exist_ok=True)
    leftover.write_bytes(b"half-written candidate")
    (sb.paths.staging / "_tmp" / "deadbeef-1").mkdir(parents=True, exist_ok=True)
    record = sb.run()
    detected = record.status == "needs_attention" and any("took over the lock" in n for n in record.notices)
    leftover.unlink()  # runbook: delete the dead run's candidate after reading its records
    ok, outcome = _healthy(sb, sb.run(), baseline)
    return ("a run killed mid-build: lock with a dead PID, half-written candidate, staging temp folder",
            detected, f"next run takes over the stale lock: {record.status}, notice names run_crashed",
            "read the dead run's run.json and dbt.log; delete its candidate", ok, outcome)


def d5_lost_partition(sb: Sandbox, baseline: Decimal):
    # Since ADR 0015 the default run rebuilds the current layer from staging,
    # so a lost partition is simply recreated. Detection matters in
    # incremental mode, which trusts what is on disk: reconcile must catch it.
    before = sb.fingerprint()
    shutil.rmtree(sb.paths.current / "sales_lines" / "invoice_month=2010-12")
    first = sb.run(refresh_mode="incremental")
    detected = (_failed_stage(first) == "reconcile" and "missing from current for no recorded reason" in _error(first)
                and sb.fingerprint() == before)
    ok, outcome = _healthy(sb, sb.run(), baseline)  # the default full rebuild recreates it
    return ("data/current/sales_lines/invoice_month=2010-12 deleted", detected,
            "incremental run fails at reconcile: rows missing from current for no recorded reason; "
            "published warehouse untouched",
            "run (the default full rebuild recreates the partition from staging)", ok, outcome)


def d6_corrupted_warehouse(sb: Sandbox, baseline: Decimal):
    data = sb.paths.warehouse.read_bytes()
    sb.paths.warehouse.write_bytes(data[: len(data) // 3])
    try:
        duckdb.connect(str(sb.paths.warehouse), read_only=True).close()
        readers_fail = False
    except duckdb.Error:
        readers_fail = True
    record = sb.run()
    detected = readers_fail and any("unreadable" in n for n in record.notices)
    ok, outcome = _healthy(sb, sb.run(), baseline)
    return ("the published retail.duckdb truncated to a third (disk fault)", detected,
            f"readers get an IO error; the next run notes it ({record.status}) and replaces the file",
            "run (or rollback, if a readable previous build exists)", ok, outcome)


def d7_broken_dbt_model(sb: Sandbox, baseline: Decimal, project_dir: Path):
    before = sb.fingerprint()
    broken = sb.base / "dbt_broken"
    shutil.copytree(project_dir, broken, ignore=shutil.ignore_patterns("target", "logs"))
    model = broken / "models" / "staging" / "stg_sales_lines.sql"
    model.write_text(model.read_text().replace("    quantity,\n", "    quantity::bigint as quantity,\n", 1))
    old = os.environ.get("RW_DBT_PROJECT_DIR")
    os.environ["RW_DBT_PROJECT_DIR"] = str(broken)
    try:
        first = sb.run()
    finally:
        os.environ.pop("RW_DBT_PROJECT_DIR")
        if old is not None:
            os.environ["RW_DBT_PROJECT_DIR"] = old
    detected = _failed_stage(first) == "dbt_build" and sb.fingerprint() == before
    ok, outcome = _healthy(sb, sb.run(), baseline)
    return ("a code change that breaks stg_sales_lines' contract (quantity INTEGER → BIGINT)", detected,
            "run fails at dbt_build (contract error); readers keep the last good build, byte for byte",
            "fix or revert the code, then run", ok, outcome)


def d8_bad_publish_rollback(sb: Sandbox, baseline: Decimal, project_dir: Path):
    sb.run()  # a second good run, so a previous build exists
    changed = sb.base / "dbt_changed"
    shutil.copytree(project_dir, changed, ignore=shutil.ignore_patterns("target", "logs"))
    sql = changed / "models" / "marts" / "mart_sales_monthly.sql"
    sql.write_text(sql.read_text().replace("    m.days_in_month,\n", "", 1))
    yml = changed / "models" / "marts" / "_marts.yml"
    yml.write_text(yml.read_text().replace("      - {name: days_in_month, data_type: bigint}\n", "", 1))
    os.environ["RW_DBT_PROJECT_DIR"] = str(changed)
    try:
        published = sb.run(allow_schema_change=True)
    finally:
        os.environ.pop("RW_DBT_PROJECT_DIR")

    def has_column() -> bool:
        con = duckdb.connect(str(sb.paths.warehouse), read_only=True)
        try:
            return bool(con.execute(
                "SELECT count(*) FROM information_schema.columns WHERE table_name = 'mart_sales_monthly' "
                "AND column_name = 'days_in_month'").fetchone()[0])
        finally:
            con.close()

    detected = published.status == "needs_attention" and not has_column()
    result = rollback(sb.paths)
    restored = has_column() and sb.net_sales() == baseline and sb.paths.previous.exists()
    return ("a breaking mart change published with --allow-schema-change; a dashboard breaks", detected,
            "run needs attention: notice + schema_changes.jsonl name main_marts.mart_sales_monthly.days_in_month",
            "rollback (restores the previous build in one rename; the bad one is kept as retail.rolled_back.duckdb)",
            restored, f"{result['status']}: days_in_month back, net sales £{sb.net_sales()}")


DRILLS: list[tuple[str, str, Callable]] = [
    ("D1", "Same file delivered twice", d1_redelivered_file),
    ("D2", "Source changed its file layout", d2_unknown_layout),
    ("D3", "Sale dated in the future", d3_mistyped_year),
    ("D4", "Run crashed half-way", d4_crashed_run),
    ("D5", "Current-layer partition lost", d5_lost_partition),
    ("D6", "Published warehouse corrupted", d6_corrupted_warehouse),
    ("D7", "Code change breaks a model", d7_broken_dbt_model),
    ("D8", "Bad publish needs rolling back", d8_bad_publish_rollback),
]
NEEDS_PROJECT = {"D7", "D8"}


def run_drills(contracts: Path, fixture_dir: Path, project_dir: Path, *,
               only: list[str] | None = None, workdir: Path | None = None) -> list[DrillResult]:
    workdir = workdir or Path(tempfile.mkdtemp(prefix="rw_drills_"))
    template = Sandbox(workdir / "template", contracts, fixture_dir)
    for name in ("online_retail_synthetic_v1.csv", "online_retail_synthetic_malformed_v1.csv"):
        template.drop(SALES, name)
    for name in fixtures.CUSTOMER_CHANGES:
        template.drop(CHANGES, fixtures.customer_changes_filename(name))
    first = template.run()
    if first.status != "succeeded":
        raise RuntimeError(f"baseline run did not succeed: {first.status} {_error(first)}")
    baseline = template.net_sales()

    results = []
    for drill_id, title, func in DRILLS:
        if only and drill_id not in only:
            continue
        sb = Sandbox(workdir / drill_id, contracts, fixture_dir)
        shutil.copytree(template.base, sb.base)
        started = time.perf_counter()
        args = (sb, baseline, project_dir) if drill_id in NEEDS_PROJECT else (sb, baseline)
        injected, detected, detection, recovery, recovered, outcome = func(*args)
        results.append(DrillResult(drill_id, title, injected, detected, detection, recovery, recovered,
                                   outcome, round(time.perf_counter() - started, 1)))
    return results


def format_results(results: list[DrillResult]) -> str:
    lines = []
    for r in results:
        lines.append(f"{r.id}  {'PASS' if r.passed else 'FAIL'}  {r.title}  ({r.seconds:.1f}s)")
        lines.append(f"    injected:  {r.injected}")
        lines.append(f"    detected:  {'yes' if r.detected else 'NO'}: {r.detection}")
        lines.append(f"    recovery:  {r.recovery}")
        lines.append(f"    recovered: {'yes' if r.recovered else 'NO'}: {r.outcome}")
    passed = sum(r.passed for r in results)
    lines.append(f"\n{passed}/{len(results)} drills passed")
    return "\n".join(lines)


def results_markdown(results: list[DrillResult], when: str) -> str:
    rows = [
        "# Incident drill results",
        "",
        f"Generated by `python -m retail_warehouse drill --out docs/drill_results.md` on {when}. "
        "Every drill runs in a throwaway copy of the pipeline; every incident is synthetic. "
        "How to recognise and fix each one: [runbook.md](runbook.md).",
        "",
        "| ID | Incident | Detected by | Recovery | Result |",
        "|---|---|---|---|---|",
    ]
    for r in results:
        rows.append(
            f"| [{r.id}](runbook.md#{r.id.lower()}) | {r.title}: {r.injected} | {r.detection} | {r.recovery} | "
            f"{'✅' if r.passed else '❌'} {r.outcome} |"
        )
    rows += ["", f"**{sum(r.passed for r in results)}/{len(results)} passed.**", ""]
    return "\n".join(rows)
