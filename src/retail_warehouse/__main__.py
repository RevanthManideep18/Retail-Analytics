"""Command line for the Retail Analytics Warehouse.

    python -m retail_warehouse generate-fixture
    python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
    python -m retail_warehouse manifest
    python -m retail_warehouse verify-raw
    python -m retail_warehouse stage [--ingestion-id ID]
    python -m retail_warehouse inspect-staging
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

import duckdb

from retail_warehouse import fixtures
from retail_warehouse.ingest import IngestionError, Manifest, ingest_file, verify_raw
from retail_warehouse.stage import (
    StagingContract,
    StagingError,
    accepted_ingestions,
    stage_ingestion,
)
from retail_warehouse.staging_store import rejected_lines_sql, sales_lines_sql, write_staging

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_DIR = PROJECT_ROOT / "contracts"
RAW_ROOT = PROJECT_ROOT / "data" / "raw"
STAGING_ROOT = PROJECT_ROOT / "data" / "staging"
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
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    contract = StagingContract.load(STAGING_CONTRACT)
    ids = args.ingestion_id or accepted_ingestions(args.raw_root)
    if not ids:
        logger.error("No accepted ingestions to stage; run `ingest` first")
        return 1
    for ingestion_id in ids:
        started = time.perf_counter()
        try:
            result = stage_ingestion(args.raw_root, ingestion_id, contract)
        except StagingError as error:
            logger.error("Staging failed: %s", error)
            return 1
        written = write_staging(result, args.staging_root, STAGING_CONTRACT)
        logger.info(
            "Staged %s: %d in → %d accepted, %d rejected in %.3fs (peak RSS %.1f MiB)",
            ingestion_id, result.input_count, written.accepted, written.rejected,
            time.perf_counter() - started, written.peak_rss_mb,
        )
        print(f"\n{ingestion_id}: {result.input_count} records → "
              f"{written.accepted} accepted, {written.rejected} rejected")
        if result.rejected:
            print("  reject reasons:", ", ".join(f"{k}={v}" for k, v in sorted(result.reason_counts().items())))
        if result.accepted:
            print("  flags:         ", ", ".join(f"{k}={v}" for k, v in sorted(result.flag_counts().items())))
        print("  partitions:    ", ", ".join(f"{m}={n}" for m, n in written.partitions.items()) or "none")
        for path in written.files_written:
            print(f"  wrote   {path}")
        for path in written.files_removed:
            print(f"  removed {path}")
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
        )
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
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate-fixture", help="write the deterministic synthetic CSV")
    generate.add_argument("--out", type=Path, default=FIXTURE_PATH)
    generate.add_argument("--malformed-out", type=Path, default=MALFORMED_PATH)
    generate.set_defaults(handler=cmd_generate_fixture)

    stage = commands.add_parser("stage", help="validate accepted raw files into partitioned Parquet")
    stage.add_argument("--ingestion-id", action="append", help="repeatable; default: all accepted")
    stage.set_defaults(handler=cmd_stage)

    commands.add_parser(
        "inspect-staging", help="row counts per partition and source, reject reasons"
    ).set_defaults(handler=cmd_inspect_staging)

    ingest = commands.add_parser("ingest", help="land one file in the raw layer")
    ingest.add_argument("path", type=Path)
    ingest.add_argument("--source-name", required=True, help="a key from contracts/sources.json")
    ingest.set_defaults(handler=cmd_ingest)

    commands.add_parser("manifest", help="list ingestion attempts").set_defaults(handler=cmd_manifest)
    commands.add_parser("verify-raw", help="re-hash stored raw files").set_defaults(handler=cmd_verify_raw)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
