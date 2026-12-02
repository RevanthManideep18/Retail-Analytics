"""Command line for the Retail Analytics Warehouse.

    python -m retail_warehouse generate-fixture
    python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
    python -m retail_warehouse manifest
    python -m retail_warehouse verify-raw
    python -m retail_warehouse stage [--all | --ingestion-id ID]
    python -m retail_warehouse inspect-staging
    python -m retail_warehouse refresh-current [--full | --backfill-from YYYY-MM --backfill-to YYYY-MM]
    python -m retail_warehouse verify-current
    python -m retail_warehouse dbt [build | test | run | ...]
    python -m retail_warehouse reconcile
    python -m retail_warehouse report [--out reports/retail_report.md]
    python -m retail_warehouse run [--allow-schema-change]       # the whole pipeline, once
    python -m retail_warehouse runs                              # recent runs
    python -m retail_warehouse run-status [RUN_ID]               # stages of one run
    python -m retail_warehouse rollback                          # put the previous build back
    python -m retail_warehouse retract ING_ID --reason "..."     # take an ingestion out (bytes kept)
    python -m retail_warehouse drill [--only D5]                 # incident drills in a sandbox
    python -m retail_warehouse benchmark [--rows N ...]          # incremental vs full, by data size
    python -m retail_warehouse lineage [--out docs/lineage.md]   # tables and net sales, source to report
    python -m retail_warehouse test-report [--out docs/test_report.md]   # after pytest --junitxml
    python -m retail_warehouse fetch-uci [--rows 50000]          # optional real data → data/uci/inbox
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import duckdb

from retail_warehouse import fixtures
from retail_warehouse.current import (
    DEFAULT_LOOKBACK_DAYS,
    RefreshError,
    parse_backfill_range,
    refresh_current,
    verify_current,
)
from retail_warehouse.dbt_runner import run_dbt
from retail_warehouse.reconcile import format_reconciliation, reconcile
from retail_warehouse.report import write_report
from retail_warehouse.runner import (
    DEFAULT_SETTLE_SECONDS, Paths, Runner, RunLocked, StageFailed, format_run, retract_ingestion, rollback,
)
from retail_warehouse.ingest import IngestionError, Manifest, ingest_file, verify_raw
from retail_warehouse.stage import (
    DEFAULT_CHUNK_ROWS,
    StagingContract,
    StagingError,
    accepted_ingestions,
    stage_ingestion_chunks,
)
from retail_warehouse.staging_store import (
    rejected_lines_sql,
    sales_lines_sql,
    staged_ingestions,
    write_staging,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_DIR = PROJECT_ROOT / "contracts"
RAW_ROOT = PROJECT_ROOT / "data" / "raw"
STAGING_ROOT = PROJECT_ROOT / "data" / "staging"
CURRENT_ROOT = PROJECT_ROOT / "data" / "current"
WAREHOUSE_PATH = PROJECT_ROOT / "data" / "warehouse" / "retail.duckdb"
REPORT_PATH = PROJECT_ROOT / "reports" / "retail_report.md"
INBOX_ROOT = PROJECT_ROOT / "data" / "inbox"
RUNS_ROOT = PROJECT_ROOT / "data" / "runs"
FIXTURE_DIR = PROJECT_ROOT / "data" / "fixtures"
FIXTURE_PATH = FIXTURE_DIR / f"online_retail_synthetic_v{fixtures.FIXTURE_VERSION}.csv"
MALFORMED_PATH = FIXTURE_DIR / f"online_retail_synthetic_malformed_v{fixtures.MALFORMED_VERSION}.csv"
STAGING_CONTRACT = CONTRACTS_DIR / "sales_line_staging.v1.json"

logger = logging.getLogger("retail_warehouse")


def cmd_generate_fixture(args: argparse.Namespace) -> int:
    path = fixtures.write_fixture(args.out)
    print(f"SYNTHETIC fixture v{fixtures.FIXTURE_VERSION} (seed {fixtures.SEED}) written to {path}")
    print(f"rows: {len(fixtures.generate_rows())}, scenarios: {len(fixtures.SCENARIOS)}")
    malformed = fixtures.write_malformed_fixture(args.malformed_out)
    print(f"SYNTHETIC malformed fixture v{fixtures.MALFORMED_VERSION} written to {malformed}")
    print(f"rows: {len(fixtures.MALFORMED_ROWS)} (1 valid control row, the rest break staging rules)")
    for name, rows in fixtures.DELIVERIES.items():
        path = fixtures.write_delivery(name, args.out.parent / fixtures.delivery_filename(name))
        print(f"SYNTHETIC delivery {name} written to {path} ({len(rows)} rows)")
    for name, rows in fixtures.CUSTOMER_CHANGES.items():
        path = fixtures.write_customer_changes(name, args.out.parent / fixtures.customer_changes_filename(name))
        print(f"SYNTHETIC customer changes {name} written to {path} ({len(rows)} rows)")
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    contract = StagingContract.load(STAGING_CONTRACT)
    ids = args.ingestion_id or accepted_ingestions(args.raw_root)
    if not ids:
        logger.error("No accepted ingestions to stage; run `ingest` first")
        return 1
    if not args.ingestion_id and not args.all:
        # File-level incremental: raw files never change, so staged ones are done.
        done = staged_ingestions(args.staging_root)
        skipped = [i for i in ids if i in done]
        ids = [i for i in ids if i not in done]
        if skipped:
            print(f"skipped {len(skipped)} already-staged file(s) (use --all to re-stage)")
        if not ids:
            print("nothing new to stage")
            return 0
    for ingestion_id in ids:
        try:
            chunks = stage_ingestion_chunks(args.raw_root, ingestion_id, contract, args.chunk_rows)
            written = write_staging(chunks, args.staging_root, STAGING_CONTRACT)
        except StagingError as error:
            logger.error("Staging failed: %s", error)
            return 1
        logger.info(
            "Staged %s: %d in → %d accepted, %d rejected in %d chunk(s), %.3fs (peak RSS %.1f MiB)",
            ingestion_id, written.input_count, written.accepted, written.rejected, written.chunks,
            written.elapsed_seconds, written.peak_rss_mb,
        )
        print(f"\n{ingestion_id}: {written.input_count} records → "
              f"{written.accepted} accepted, {written.rejected} rejected")
        if written.reject_reasons:
            print("  reject reasons:", ", ".join(f"{k}={v}" for k, v in written.reject_reasons.items()))
        if written.flags:
            print("  flags:         ", ", ".join(f"{k}={v}" for k, v in written.flags.items()))
        print("  partitions:    ", ", ".join(f"{m}={n}" for m, n in written.partitions.items()) or "none")
        for path in written.files_written:
            print(f"  wrote   {path}")
        for path in written.files_removed:
            print(f"  removed {path}")
    return 0


def cmd_refresh_current(args: argparse.Namespace) -> int:
    try:
        if args.full and (args.backfill_from or args.backfill_to):
            raise RefreshError("use either --full or a backfill range, not both")
        if bool(args.backfill_from) != bool(args.backfill_to):
            raise RefreshError("a backfill needs both --backfill-from and --backfill-to")
        backfill = parse_backfill_range(args.backfill_from, args.backfill_to) if args.backfill_from else None
        mode = "full" if args.full else "backfill" if backfill else "incremental"
        result = refresh_current(
            args.staging_root, args.current_root, args.raw_root,
            mode=mode, lookback_days=args.lookback_days, backfill=backfill,
        )
    except RefreshError as error:
        logger.error("Refresh failed: %s", error)
        return 1
    logger.info("Refresh %s in %.3fs (peak RSS %.1f MiB)", result.mode, result.elapsed_seconds, result.peak_rss_mb)
    print(f"mode:            {result.mode}")
    print(f"new files:       {', '.join(result.new_ingestions) or 'none'}")
    print(f"watermark:       {result.watermark_before} -> {result.watermark_after}")
    if result.window_start:
        print(f"window starts:   {result.window_start} (rebuilt from the start of that month)")
    print("months rebuilt:  " + (", ".join(f"{m}={n}" for m, n in result.months_rebuilt.items()) or "none"))
    if result.months_removed:
        print("months removed:  " + ", ".join(result.months_removed))
    if result.corrections:
        print("corrections:")
        for c in result.corrections:
            old_q, new_q, old_a, new_a = (
                "-" if v is None else v
                for v in (c["old_quantity"], c["new_quantity"], c["old_amount"], c["new_amount"])
            )
            print(f"  {c['invoice_month']}  {c['line_key']:22} {c['change']:8} "
                  f"qty {old_q} -> {new_q}, amount {old_a} -> {new_a}")
    if result.unresolved_corrections:
        print("UNRESOLVED CORRECTIONS (newest version has rejected lines; last valid version still published):")
        for u in result.unresolved_corrections:
            print(f"  {u['invoice_month']}  {u['invoice_no']}: published {u['published_lines']} line(s), "
                  f"amount {u['published_amount']} from {u['published_ingestion_id']}")
            print(f"           rejected in {u['rejected_ingestion_id']} (arrived {u['rejected_arrived_at_utc'][:19]}), "
                  f"records {u['rejected_record_numbers']}: {', '.join(u['reasons'])}")
    needs_action = bool(result.unresolved_corrections)
    if result.pending_backfill:
        needs_action = True
        print("PENDING BACKFILL (changes older than the window, not yet published):")
        for month, counts in result.pending_backfill.items():
            print(f"  {month}: {counts['new_rows']} new row(s), {counts['superseded_rows']} superseded row(s)")
        months = sorted(result.pending_backfill)
        print(f"  fix with: refresh-current --backfill-from {months[0]} --backfill-to {months[-1]}")
    return 3 if needs_action else 0  # 3: it worked, but someone needs to act


def cmd_verify_current(args: argparse.Namespace) -> int:
    try:
        diffs = verify_current(args.staging_root, args.current_root, args.raw_root)
    except RefreshError as error:
        logger.error("Verify failed: %s", error)
        return 1
    if not diffs:
        print("current layer OK: identical to a full rebuild from staging")
        return 0
    print("current layer differs from a full rebuild:")
    print(f"{'month':8} {'rows exp':>8} {'rows pub':>8} {'amount exp':>12} {'amount pub':>12} {'missing':>7} {'extra':>5}")
    for d in diffs:
        print(f"{d['invoice_month']:8} {d['expected_rows']:>8} {d['published_rows']:>8} "
              f"{d['expected_amount']:>12} {d['published_amount']:>12} {d['missing_rows']:>7} {d['extra_rows']:>5}")
    return 1


def cmd_dbt(args: argparse.Namespace) -> int:
    dbt_args = args.dbt_args or ["build"]
    if dbt_args[0] == "--":
        dbt_args = dbt_args[1:]
    result = run_dbt(
        dbt_args,
        current_root=args.current_root,
        staging_root=args.staging_root,
        warehouse_path=args.warehouse_path,
        raw_root=args.raw_root,
    )
    if result.exception is not None:
        logger.error("dbt could not run: %s", result.exception)
    return 0 if result.success else 1


def cmd_reconcile(args: argparse.Namespace) -> int:
    rec = reconcile(args.raw_root, args.staging_root, args.current_root, args.warehouse_path)
    print(format_reconciliation(rec))
    return 0 if rec.ok else 1


def cmd_report(args: argparse.Namespace) -> int:
    rec = write_report(args.out, args.raw_root, args.staging_root, args.current_root, args.warehouse_path)
    print(f"report written to {args.out}")
    if not rec.ok:
        logger.error("Reconciliation failed: the report starts with a warning; don't publish it")
        return 1
    return 0


def _paths(args: argparse.Namespace) -> Paths:
    return Paths(
        inbox=getattr(args, "inbox", INBOX_ROOT), raw=args.raw_root, staging=args.staging_root,
        current=args.current_root, warehouse=args.warehouse_path, runs=args.runs_root,
        report=getattr(args, "report_out", REPORT_PATH), contracts=CONTRACTS_DIR, staging_contract=STAGING_CONTRACT,
    )


def cmd_run(args: argparse.Namespace) -> int:
    paths = _paths(args)
    runner = Runner(
        paths, max_attempts=args.max_attempts, allow_schema_change=args.allow_schema_change,
        refresh_mode="incremental" if args.incremental else "full", lookback_days=args.lookback_days,
        settle_seconds=args.settle_seconds,
    )
    try:
        record = runner.run()
    except RunLocked as error:
        logger.error("Not started: %s", error)
        return 1
    print(format_run(json.loads((args.runs_root / record.run_id / "run.json").read_text())))
    return record.exit_code


def cmd_rollback(args: argparse.Namespace) -> int:
    try:
        result = rollback(_paths(args))
    except (RunLocked, StageFailed) as error:
        logger.error("Not rolled back: %s", error)
        return 1
    print(f"{result['run_id']}: previous build restored to {args.warehouse_path}")
    print(f"the replaced build is kept as {result['kept_as']}")
    print("next: fix the cause; `report` now warns that the warehouse is behind the current layer")
    return 0


def cmd_retract(args: argparse.Namespace) -> int:
    try:
        result = retract_ingestion(_paths(args), args.ingestion_id, args.reason)
    except (RunLocked, IngestionError) as error:
        logger.error("Not retracted: %s", error)
        return 1
    print(f"{result['retraction_id']}: {args.ingestion_id} ({result['original_filename']}) retracted")
    print(f"  reason: {result['reason']}")
    print("  the raw bytes are kept; the manifest now lists it as 'retracted'")
    for path in result["staging_removed"]:
        print(f"  removed staging {path}")
    print("next: `run` rebuilds the current layer and the warehouse without it "
          "(the restatement check will name the past months that change)")
    return 0


def cmd_drill(args: argparse.Namespace) -> int:
    from datetime import UTC, datetime

    from retail_warehouse.dbt_runner import DBT_PROJECT_DIR
    from retail_warehouse.drills import format_results, results_markdown, run_drills

    logging.getLogger().setLevel(logging.WARNING)  # the drills' own runs are noisy
    results = run_drills(CONTRACTS_DIR, FIXTURE_DIR, DBT_PROJECT_DIR, only=args.only)
    print(format_results(results))
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(results_markdown(results, f"{datetime.now(UTC):%Y-%m-%d}"), encoding="utf-8")
        print(f"wrote {args.out}")
    return 0 if all(r.passed for r in results) else 1


def cmd_benchmark(args: argparse.Namespace) -> int:
    import platform
    from datetime import UTC, datetime

    from retail_warehouse.benchmark import benchmark, format_results, results_markdown

    logging.getLogger().setLevel(logging.WARNING)
    results = []
    for rows in sorted(args.rows or [10_000, 100_000, 500_000]):
        print(f"benchmarking {rows:,} rows ...", flush=True)
        results.append(benchmark(rows, CONTRACTS_DIR, FIXTURE_DIR))
    print(format_results(results))
    if args.out:
        machine = f"{platform.system()} {platform.machine()}, Python {platform.python_version()}, DuckDB {duckdb.__version__}"
        args.out.write_text(results_markdown(results, f"{datetime.now(UTC):%Y-%m-%d}", machine), encoding="utf-8")
        print(f"wrote {args.out}")
    return 0 if all(r.identical for r in results) else 1


def cmd_lineage(args: argparse.Namespace) -> int:
    from datetime import UTC, datetime

    from retail_warehouse.dbt_runner import DBT_PROJECT_DIR
    from retail_warehouse.lineage import build_graph, check_trace, consumers, parse_manifest, to_markdown

    def parse(target: Path):
        return run_dbt(["parse"], current_root=args.current_root, staging_root=args.staging_root,
                       warehouse_path=args.warehouse_path, raw_root=args.raw_root, target_path=target)

    manifest = parse_manifest(DBT_PROJECT_DIR, parse)
    graph = build_graph(manifest, consumers(Path(__file__).with_name("report.py"), PROJECT_ROOT / "sql"))
    problems = check_trace(graph["models"], CONTRACTS_DIR)
    if problems:
        logger.error("net sales trace names columns that don't exist: %s", ", ".join(problems))
        return 1
    text = to_markdown(graph, f"{datetime.now(UTC):%Y-%m-%d}")
    if args.out:
        args.out.write_text(text, encoding="utf-8")
        print(f"wrote {args.out}: {len(graph['models'])} models, {len(graph['sources'])} sources, "
              f"{len(graph['reads'])} consumers")
    else:
        print(text)
    return 0


def cmd_test_report(args: argparse.Namespace) -> int:
    from datetime import UTC, datetime

    from retail_warehouse.test_report import latest_dbt_target, read_dbt, read_junit, to_markdown

    if not args.junit.exists():
        logger.error("%s not found; run: .venv/bin/python -m pytest --junitxml=%s", args.junit, args.junit)
        return 1
    cases = read_junit(args.junit)
    target = latest_dbt_target(args.runs_root)
    text = to_markdown(cases, read_dbt(target) if target else None, f"{datetime.now(UTC):%Y-%m-%d}")
    if args.out:
        args.out.write_text(text, encoding="utf-8")
        print(f"wrote {args.out}")
    else:
        print(text)
    return 0 if all(c["status"] != "failed" for c in cases) else 1


def cmd_fetch_uci(args: argparse.Namespace) -> int:
    from retail_warehouse.uci import UCI_URL, convert, download

    zip_path = args.zip
    if zip_path is None:
        zip_path = PROJECT_ROOT / "data" / "uci" / "download" / "online_retail.zip"
        if not zip_path.exists():
            print(f"downloading {UCI_URL} ...", flush=True)
            download(zip_path)
    out = args.inbox / "uci_online_retail" / f"uci_online_retail_first{args.rows}.csv"
    count = convert(zip_path, out, args.rows)
    if count < args.rows:  # the whole dataset fit under the limit: say so in the name
        out = out.replace(out.with_name("uci_online_retail_all.csv"))
    print(f"wrote {count:,} rows to {out}")
    print("Chen, D. (2015). Online Retail [Dataset]. UCI Machine Learning Repository. "
          "https://doi.org/10.24432/C5BW33 (CC BY 4.0)")
    return 0


def cmd_runs(args: argparse.Namespace) -> int:
    index = args.runs_root / "runs.jsonl"
    runs = [json.loads(line) for line in index.read_text().splitlines()] if index.exists() else []
    if not runs:
        print("no runs yet")
        return 0
    print(f"{'run_id':32} {'status':16} {'seconds':>8}  failed stage / notices")
    for r in runs[-args.limit:]:
        extra = r["failed_stage"] or (f"{r['notices']} notice(s)" if r["notices"] else "")
        print(f"{r['run_id']:32} {r['status']:16} {r['seconds']:>8.2f}  {extra}")
    return 0


def cmd_run_status(args: argparse.Namespace) -> int:
    if args.run_id:
        path = args.runs_root / args.run_id / "run.json"
    else:
        candidates = sorted(args.runs_root.glob("run_*/run.json"))
        path = candidates[-1] if candidates else None
    if not path or not path.exists():
        print("no such run")
        return 1
    print(format_run(json.loads(path.read_text())))
    return 0


def cmd_inspect_staging(args: argparse.Namespace) -> int:
    sales = args.staging_root / "sales_lines"
    if not any(sales.glob("invoice_month=*/*.parquet")):
        print("no staged sales lines yet; run `stage` first")
        return 0
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    print("Staged sales lines by partition and source file:")
    print(con.sql(
        f"SELECT invoice_month, source_file_sha256[1:16] AS source_file, count(*) AS rows, "
        f"sum(line_amount) AS amount FROM {sales_lines_sql(args.staging_root)} "
        f"GROUP BY ALL ORDER BY ALL"
    ))
    if any((args.staging_root / "rejected_lines").glob("*.parquet")):
        print("Rejected lines by reason:")
        print(con.sql(
            f"SELECT reason, count(*) AS rows FROM "
            f"(SELECT unnest(reasons) AS reason FROM {rejected_lines_sql(args.staging_root)}) "
            f"GROUP BY ALL ORDER BY rows DESC, reason"
        ))
    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    started = time.perf_counter()
    try:
        record = ingest_file(args.path, args.source_name, args.raw_root, CONTRACTS_DIR)
    except IngestionError as error:
        logger.error("Ingestion failed: %s", error)
        return 1
    elapsed = time.perf_counter() - started
    logger.info(
        "Ingested %s: status=%s rows=%s bytes=%d in %.3fs",
        record["original_filename"], record["status"], record["row_count"],
        record["byte_size"], elapsed,
    )
    for key in ("ingestion_id", "status", "duplicate_of", "source_name", "source_synthetic",
                "sha256", "byte_size", "row_count", "contract", "schema_version",
                "schema_diff", "stored_path"):
        print(f"{key:18} {record[key]}")
    # Exit 0 for duplicates (a safe no-op) but 2 for rejected files, so a
    # scheduler notices that something arrived that staging won't use.
    return 2 if record["status"].startswith("rejected") else 0


def cmd_manifest(args: argparse.Namespace) -> int:
    records = Manifest(args.raw_root / "manifest.jsonl").records()
    if not records:
        print("manifest is empty")
        return 0
    print(f"{'ingested_at_utc':26} {'status':20} {'rows':>5} {'schema':>6}  {'sha256':12}  file")
    for r in records:
        print(
            f"{r['ingested_at_utc'][:26]:26} {r['status']:20} {str(r['row_count']):>5} "
            f"{str(r['schema_version']):>6}  {r['sha256'][:12]}  {r['original_filename']}"
            + (f"  [{r['ingestion_id']}]" if args.ids else "")
        )
        if r["status"] == "retracted":
            print(f"{'':26} └ retracted {r['retracted_at_utc'][:19]}: {r['retraction_reason']}")
    return 0


def cmd_verify_raw(args: argparse.Namespace) -> int:
    problems = verify_raw(args.raw_root)
    for path, problem in problems:
        print(f"PROBLEM {path}: {problem}")
    print("raw layer OK: every stored file matches its manifest hash" if not problems
          else f"{len(problems)} problem(s) found")
    return 1 if problems else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m retail_warehouse")
    parser.add_argument("--raw-root", type=Path, default=RAW_ROOT)
    parser.add_argument("--staging-root", type=Path, default=STAGING_ROOT)
    parser.add_argument("--current-root", type=Path, default=CURRENT_ROOT)
    parser.add_argument("--warehouse-path", type=Path, default=WAREHOUSE_PATH)
    parser.add_argument("--runs-root", type=Path, default=RUNS_ROOT)
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate-fixture", help="write the deterministic synthetic CSV")
    generate.add_argument("--out", type=Path, default=FIXTURE_PATH)
    generate.add_argument("--malformed-out", type=Path, default=MALFORMED_PATH)
    generate.set_defaults(handler=cmd_generate_fixture)

    stage = commands.add_parser("stage", help="validate accepted raw files into partitioned Parquet")
    stage.add_argument("--ingestion-id", action="append", help="repeatable; default: accepted files not yet staged")
    stage.add_argument("--all", action="store_true", help="re-stage every accepted file (after a rule change)")
    stage.add_argument("--chunk-rows", type=int, default=DEFAULT_CHUNK_ROWS,
                       help="records validated at once; bounds memory for large files")
    stage.set_defaults(handler=cmd_stage)

    refresh = commands.add_parser("refresh-current", help="publish the latest version of every invoice")
    refresh.add_argument("--full", action="store_true", help="rebuild every month")
    refresh.add_argument("--backfill-from", metavar="YYYY-MM", help="first month of a bounded backfill")
    refresh.add_argument("--backfill-to", metavar="YYYY-MM", help="last month of a bounded backfill")
    refresh.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    refresh.set_defaults(handler=cmd_refresh_current)

    dbt = commands.add_parser("dbt", help="run dbt (default: build = run models + all tests)")
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="passed to dbt, e.g. build, test, run")
    dbt.set_defaults(handler=cmd_dbt)

    commands.add_parser(
        "reconcile", help="follow every sales record from raw to the marts; explain each difference"
    ).set_defaults(handler=cmd_reconcile)

    run = commands.add_parser("run", help="run the whole pipeline: inbox → … → published warehouse → report")
    run.add_argument("--inbox", type=Path, default=INBOX_ROOT, help="folders named after sources, e.g. inbox/online_retail_synthetic/")
    run.add_argument("--report-out", type=Path, default=REPORT_PATH)
    run.add_argument("--allow-schema-change", action="store_true", help="publish even if public mart columns are removed or retyped")
    run.add_argument("--max-attempts", type=int, default=3, help="per stage, for transient errors only")
    run.add_argument("--settle-seconds", type=float, default=DEFAULT_SETTLE_SECONDS,
                     help="skip inbox files changed more recently than this (may still be arriving)")
    run.add_argument("--incremental", action="store_true",
                     help="refresh the current layer from the watermark instead of rebuilding it (ADR 0015)")
    run.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS, help="with --incremental")
    run.set_defaults(handler=cmd_run)

    commands.add_parser(
        "rollback", help="put the previous published build back (keeps the replaced one)"
    ).set_defaults(handler=cmd_rollback)

    retract_cmd = commands.add_parser("retract", help="take an ingestion out of the pipeline; raw bytes are kept")
    retract_cmd.add_argument("ingestion_id", help="from `manifest --ids` or the run's notices")
    retract_cmd.add_argument("--reason", required=True, help="why; recorded in the manifest")
    retract_cmd.set_defaults(handler=cmd_retract)

    drill = commands.add_parser("drill", help="break a sandbox copy on purpose, recover, verify (docs/runbook.md)")
    drill.add_argument("--only", action="append", metavar="ID", help="e.g. D5; repeatable; default: all")
    drill.add_argument("--out", type=Path, help="also write a Markdown results table")
    drill.set_defaults(handler=cmd_drill)

    bench = commands.add_parser("benchmark", help="time incremental vs full refresh on generated data")
    bench.add_argument("--rows", type=int, action="append", help="history size; repeatable (default 10k, 100k, 500k)")
    bench.add_argument("--out", type=Path, help="also write a Markdown report")
    bench.set_defaults(handler=cmd_benchmark)

    lineage = commands.add_parser("lineage", help="table and column lineage from dbt's manifest (Mermaid)")
    lineage.add_argument("--out", type=Path, help="write Markdown here instead of printing it")
    lineage.set_defaults(handler=cmd_lineage)

    test_report = commands.add_parser("test-report", help="summarise pytest (JUnit XML) and dbt test results")
    test_report.add_argument("--junit", type=Path, default=PROJECT_ROOT / "reports" / "pytest.xml")
    test_report.add_argument("--out", type=Path, help="write Markdown here instead of printing it")
    test_report.set_defaults(handler=cmd_test_report)

    uci = commands.add_parser("fetch-uci", help="optional: real UCI Online Retail rows → a separate inbox")
    uci.add_argument("--rows", type=int, default=50_000, help="first N data rows (default 50,000)")
    uci.add_argument("--zip", type=Path, help="use a downloaded online+retail.zip instead of downloading")
    uci.add_argument("--inbox", type=Path, default=PROJECT_ROOT / "data" / "uci" / "inbox")
    uci.set_defaults(handler=cmd_fetch_uci)

    runs = commands.add_parser("runs", help="list recent runs")
    runs.add_argument("--limit", type=int, default=10)
    runs.set_defaults(handler=cmd_runs)

    status = commands.add_parser("run-status", help="stages, timings and metrics of a run (default: latest)")
    status.add_argument("run_id", nargs="?")
    status.set_defaults(handler=cmd_run_status)

    report = commands.add_parser("report", help="write the compact Markdown report from the marts")
    report.add_argument("--out", type=Path, default=REPORT_PATH)
    report.set_defaults(handler=cmd_report)

    commands.add_parser(
        "verify-current", help="compare the current layer with a full rebuild"
    ).set_defaults(handler=cmd_verify_current)

    commands.add_parser(
        "inspect-staging", help="row counts per partition and source, reject reasons"
    ).set_defaults(handler=cmd_inspect_staging)

    ingest = commands.add_parser("ingest", help="land one file in the raw layer")
    ingest.add_argument("path", type=Path)
    ingest.add_argument("--source-name", required=True, help="a key from contracts/sources.json")
    ingest.set_defaults(handler=cmd_ingest)

    manifest_cmd = commands.add_parser("manifest", help="list ingestion attempts (and retractions)")
    manifest_cmd.add_argument("--ids", action="store_true", help="show ingestion IDs (for `retract`)")
    manifest_cmd.set_defaults(handler=cmd_manifest)
    commands.add_parser("verify-raw", help="re-hash stored raw files").set_defaults(handler=cmd_verify_raw)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
