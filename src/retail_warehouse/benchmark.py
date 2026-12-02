"""Incremental vs full rebuild of the current layer, at several data sizes.

    python -m retail_warehouse benchmark [--rows 10000 --rows 100000] [--out docs/benchmark.md]

For each size, in a throwaway folder:

1. generate a year of synthetic history (2010-12 .. 2011-11), one CSV per
   month, EVERY ROW INVENTED (seeded, so the same size gives the same data),
2. run the whole pipeline once (the initial load), recording stage timings,
3. deliver one more day: new sales for 2011-12-01 plus a re-sent copy of
   some invoices from the last week (corrections inside the lookback),
4. on two copies of that state, refresh the current layer incrementally and
   in full, timing both and checking the results are IDENTICAL,
5. run the pipeline on the incremental copy, to see the daily run's other
   stages (dbt, reconcile, publish) at that size.

Benchmark data uses invoice numbers 100000+ and customer IDs 10000+ (more
than the fixture's ranges allow) and is never committed.
"""

from __future__ import annotations

import csv
import random
import shutil
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from retail_warehouse import fixtures
from retail_warehouse.current import current_lines_sql, refresh_current
from retail_warehouse.ingest import ingest_file
from retail_warehouse.runner import Paths, Runner
from retail_warehouse.staging_store import stage_pending

SOURCE = "online_retail_synthetic"
MONTHS = [f"2010-12"] + [f"2011-{m:02d}" for m in range(1, 12)]
PRODUCTS = [(f"9{n:04d}", f"SYNTHETIC BENCH ITEM {n}", f"{random.Random(n).randint(25, 1500) / 100:.2f}")
            for n in range(1, 501)]


def _invoice_rows(rng: random.Random, invoice: int, when: datetime) -> list[list[str]]:
    customer = str(rng.randint(10000, 19999))
    country = rng.choice(["United Kingdom"] * 8 + ["France", "Germany"])
    stamp = when.strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    for _ in range(rng.randint(1, 9)):  # 5 lines per invoice on average
        code, description, price = rng.choice(PRODUCTS)
        rows.append([str(invoice), code, description, str(rng.randint(1, 24)), stamp, price, customer, country])
    if rng.random() < 0.02:  # a cancellation now and then
        code, description, price = rows[0][1], rows[0][2], rows[0][5]
        rows.append([f"C{invoice}", code, description, f"-{rows[0][3]}", stamp, price, customer, country])
    return rows


def generate_history(rows: int, out_dir: Path, seed: int = 20101201) -> list[Path]:
    """About `rows` lines over 12 months, one file per month."""
    rng = random.Random(seed)
    per_month = rows // len(MONTHS)
    invoice, files = 100000, []
    out_dir.mkdir(parents=True, exist_ok=True)
    for month in MONTHS:
        start = datetime.strptime(month + "-01", "%Y-%m-%d")
        days = ((start + timedelta(days=32)).replace(day=1) - start).days
        month_rows: list[list[str]] = []
        while len(month_rows) < per_month:
            when = start + timedelta(days=rng.randrange(days), hours=rng.randint(8, 19), minutes=rng.randrange(60))
            if when.month == 3 and when.day >= 27 and when.hour < 2:  # skip DST-gap times: not what we measure
                continue
            invoice += 1
            month_rows.extend(_invoice_rows(rng, invoice, when))
        month_rows.sort(key=lambda r: (r[4], r[0]))
        path = out_dir / f"bench_history_{month}.csv"
        _write(path, month_rows)
        files.append(path)
    return files


def generate_delivery(history: list[Path], out: Path, new_invoices: int, resent: int, seed: int = 1) -> Path:
    """One day of new sales (2011-12-01) + a re-send of `resent` invoices from the last week of November."""
    rng = random.Random(seed)
    with history[-1].open(encoding="utf-8", newline="") as handle:
        last_month = list(csv.reader(handle))[1:]
    recent = sorted({r[0] for r in last_month if r[4] >= "2011-11-24" and not r[0].startswith("C")})
    chosen = set(rng.sample(recent, min(resent, len(recent))))
    rows = []
    for r in last_month:
        if r[0] in chosen:
            corrected = list(r)
            corrected[3] = str(int(r[3]) + 1)  # the correction: one more of each item
            rows.append(corrected)
    invoice = 900000
    for i in range(new_invoices):
        invoice += 1
        rows.extend(_invoice_rows(rng, invoice, datetime(2011, 12, 1, 8) + timedelta(minutes=i % 600)))
    _write(out, rows)
    return out


def _write(path: Path, rows: list[list[str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(fixtures.HEADER)
        writer.writerows(rows)


@dataclass
class Result:
    rows: int
    history_files: int
    initial_run_seconds: float
    initial_stages: dict[str, float]
    delivery_rows: int
    incremental_seconds: float
    incremental_months: int
    full_seconds: float
    full_months: int
    identical: bool
    daily_run_seconds: float
    daily_stages: dict[str, float]
    peak_rss_mb: float
    warehouse_mb: float


def _paths(base: Path, contracts: Path) -> Paths:
    return Paths(
        inbox=base / "inbox", raw=base / "raw", staging=base / "staging", current=base / "current",
        warehouse=base / "warehouse" / "retail.duckdb", runs=base / "runs", report=base / "report.md",
        contracts=contracts, staging_contract=contracts / "sales_line_staging.v1.json",
    )


def _same_rows(a: Path, b: Path) -> bool:
    """Every column except ingestion_id, which holds the ingestion time and so
    differs between the two copies even for identical bytes."""
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        cols = lambda root: f"SELECT * EXCLUDE (ingestion_id) FROM {current_lines_sql(root)}"  # noqa: E731
        diff = con.execute(
            f"SELECT (SELECT count(*) FROM ({cols(a)} EXCEPT ALL {cols(b)})) "
            f"+ (SELECT count(*) FROM ({cols(b)} EXCEPT ALL {cols(a)}))"
        ).fetchone()[0]
    finally:
        con.close()
    return diff == 0


def benchmark(rows: int, contracts: Path, fixture_dir: Path, workdir: Path | None = None) -> Result:
    work = Path(tempfile.mkdtemp(prefix=f"rw_bench_{rows}_", dir=workdir))
    try:
        history = generate_history(rows, work / "generated")
        base = work / "base"
        paths = _paths(base, contracts)
        (paths.inbox / SOURCE).mkdir(parents=True)
        for f in history:
            shutil.copy(f, paths.inbox / SOURCE / f.name)
        (paths.inbox / "customer_changes_synthetic").mkdir()
        for name in fixtures.CUSTOMER_CHANGES:
            filename = fixtures.customer_changes_filename(name)
            shutil.copy(fixture_dir / filename, paths.inbox / "customer_changes_synthetic" / filename)
        initial = Runner(paths, backoff_seconds=0, settle_seconds=0).run()
        if initial.status == "failed":
            raise RuntimeError(f"initial run failed: {[s.error for s in initial.stages if s.error]}")

        delivery = generate_delivery(history, work / "generated" / "bench_delivery.csv",
                                     new_invoices=max(rows // 1000, 5), resent=max(rows // 5000, 2))
        delivery_rows = sum(1 for _ in delivery.open(encoding="utf-8")) - 1
        timings, months, peak = {}, {}, 0.0
        for mode in ("incremental", "full"):
            copy = work / mode
            shutil.copytree(base, copy)
            p = _paths(copy, contracts)
            ingest_file(delivery, SOURCE, p.raw, contracts)
            stage_pending(p.raw, p.staging, p.staging_contract)
            started = time.perf_counter()
            result = refresh_current(p.staging, p.current, p.raw, mode=mode)
            timings[mode] = round(time.perf_counter() - started, 3)
            months[mode] = len(result.months_rebuilt)
            peak = max(peak, result.peak_rss_mb)
        identical = _same_rows(work / "incremental" / "current", work / "full" / "current")

        daily = Runner(_paths(work / "incremental", contracts), backoff_seconds=0, settle_seconds=0).run()
        warehouse = _paths(work / "incremental", contracts).warehouse
        result = Result(
            rows=sum(1 for f in history for _ in f.open(encoding="utf-8")) - len(history),
            history_files=len(history),
            initial_run_seconds=initial.seconds or 0,
            initial_stages={s.name: s.seconds or 0 for s in initial.stages},
            delivery_rows=delivery_rows,
            incremental_seconds=timings["incremental"], incremental_months=months["incremental"],
            full_seconds=timings["full"], full_months=months["full"],
            identical=identical,
            daily_run_seconds=daily.seconds or 0,
            daily_stages={s.name: s.seconds or 0 for s in daily.stages},
            peak_rss_mb=peak,
            warehouse_mb=round(warehouse.stat().st_size / 1_000_000, 1) if warehouse.exists() else 0,
        )
    except Exception:
        print(f"benchmark failed; its files are kept in {work}")
        raise
    shutil.rmtree(work, ignore_errors=True)  # only on success
    return result


def format_results(results: list[Result]) -> str:
    lines = [
        f"{'rows':>8} {'initial':>8} {'incr.':>7} {'full':>7} {'speed-up':>8} {'same?':>6} {'daily run':>9}  "
        "daily run: slowest stages",
    ]
    for r in results:
        slow = sorted(r.daily_stages.items(), key=lambda kv: -kv[1])[:3]
        lines.append(
            f"{r.rows:>8} {r.initial_run_seconds:>7.1f}s {r.incremental_seconds:>6.2f}s {r.full_seconds:>6.2f}s "
            f"{r.full_seconds / r.incremental_seconds:>7.1f}x {'yes' if r.identical else 'NO':>6} "
            f"{r.daily_run_seconds:>8.1f}s  " + ", ".join(f"{k} {v:.1f}s" for k, v in slow)
        )
    return "\n".join(lines)


def results_markdown(results: list[Result], when: str, machine: str) -> str:
    out = [
        "# Benchmark: incremental vs full rebuild",
        "",
        f"Generated by `python -m retail_warehouse benchmark --out docs/benchmark.md` on {when}, {machine}. "
        "Synthetic data only (see `src/retail_warehouse/benchmark.py`). One run per size, so treat small "
        "differences as noise. Conclusions: [ADR 0014](adr/0014-operations-drills-benchmark-lineage.md).",
        "",
        "## Refreshing the current layer after one day's delivery",
        "",
        "| History rows | Delivery rows | Incremental | Months rebuilt | Full rebuild | Months rebuilt | Full ÷ incremental | Same result? |",
        "|---:|---:|---:|---:|---:|---:|---:|:---:|",
    ]
    for r in results:
        out.append(
            f"| {r.rows:,} | {r.delivery_rows:,} | {r.incremental_seconds:.2f} s | {r.incremental_months} | "
            f"{r.full_seconds:.2f} s | {r.full_months} | {r.full_seconds / r.incremental_seconds:.1f}× | "
            f"{'✅' if r.identical else '❌'} |"
        )
    stages = list(results[0].daily_stages) if results else []
    out += ["", "## Whole pipeline, stage by stage (seconds)", "",
            "| History rows | Run | " + " | ".join(stages) + " | Total | Peak memory | Warehouse |",
            "|---:|---|" + "---:|" * (len(stages) + 3)]
    for r in results:
        for label, run_stages, total in (("initial load", r.initial_stages, r.initial_run_seconds),
                                         ("daily run", r.daily_stages, r.daily_run_seconds)):
            out.append(
                f"| {r.rows:,} | {label} | " + " | ".join(f"{run_stages.get(s, 0):.1f}" for s in stages)
                + f" | {total:.1f} | {r.peak_rss_mb:.0f} MiB | {r.warehouse_mb} MB |"
            )
    out.append("")
    return "\n".join(out)
