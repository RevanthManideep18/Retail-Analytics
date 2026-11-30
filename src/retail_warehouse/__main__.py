"""Command line for the Retail Analytics Warehouse.

    python -m retail_warehouse generate-fixture
    python -m retail_warehouse ingest --source-name online_retail_synthetic data/fixtures/online_retail_synthetic_v1.csv
    python -m retail_warehouse manifest
    python -m retail_warehouse verify-raw
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

from retail_warehouse import fixtures
from retail_warehouse.ingest import IngestionError, Manifest, ingest_file, verify_raw

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_DIR = PROJECT_ROOT / "contracts"
RAW_ROOT = PROJECT_ROOT / "data" / "raw"
FIXTURE_PATH = PROJECT_ROOT / "data" / "fixtures" / f"online_retail_synthetic_v{fixtures.FIXTURE_VERSION}.csv"

logger = logging.getLogger("retail_warehouse")


def cmd_generate_fixture(args: argparse.Namespace) -> int:
    path = fixtures.write_fixture(args.out)
    print(f"SYNTHETIC fixture v{fixtures.FIXTURE_VERSION} (seed {fixtures.SEED}) written to {path}")
    print(f"rows: {len(fixtures.generate_rows())}, scenarios: {len(fixtures.SCENARIOS)}")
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
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate-fixture", help="write the deterministic synthetic CSV")
    generate.add_argument("--out", type=Path, default=FIXTURE_PATH)
    generate.set_defaults(handler=cmd_generate_fixture)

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
