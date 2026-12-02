"""Write staged rows to partitioned Parquet, idempotently.

Layout (one file per month per source file):

    data/staging/sales_lines/invoice_month=YYYY-MM/part-<sha16>.parquet
    data/staging/rejected_lines/part-<sha16>.parquet   (one per source file, possibly 0 rows)
    data/staging/staging_log.jsonl

- ``invoice_month`` comes from the UK business date (``invoice_date_local``),
  so a 23:59 sale on 31 December stays in December.
- Re-staging a source file replaces *its* part files only. Other source
  files in the same month are untouched, so reruns are idempotent and
  isolated.
- Every file is written to a temp path, then atomically renamed. Parts this
  source no longer produces (for example after a rule change moved rows to
  another month) are removed.
- Column types come from the staging contract, never from type detection.

Limitation (fixed by the safe-publish step in Milestone 9): a source's
months are swapped one file at a time, so a reader running *during* a
re-stage could briefly see a mix of old and new parts for that source.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import resource
import shutil
import sys
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from retail_warehouse.stage import StagingResult, write_preview

MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
DUCKDB_MEMORY_LIMIT = "2GB"  # a soft cap well under 8 GB; DuckDB spills to disk beyond it

REJECTED_COLUMNS = {
    "source_row_id": "VARCHAR",
    "source_file_sha256": "VARCHAR",
    "source_record_number": "INTEGER",
    "ingestion_id": "VARCHAR",
    "line_key": "VARCHAR",
    "raw": "JSON",
    "reasons": "VARCHAR[]",
}


@dataclass(frozen=True)
class StagingWrite:
    ingestion_id: str
    source_file_sha256: str
    accepted: int
    rejected: int
    partitions: dict[str, int]  # month -> rows
    files_written: list[str]
    files_removed: list[str]
    elapsed_seconds: float
    peak_rss_mb: float
    chunks: int = 1
    reject_reasons: dict[str, int] = field(default_factory=dict)
    flags: dict[str, int] = field(default_factory=dict)

    @property
    def input_count(self) -> int:
        return self.accepted + self.rejected


def contract_column_types(contract_path: Path) -> dict[str, str]:
    """Column name -> DuckDB type, straight from the staging contract."""
    spec = json.loads(contract_path.read_text(encoding="utf-8"))
    return {c["name"]: c["type"].removesuffix(" NULL") for c in spec["columns"]}


def peak_rss_mb() -> float:
    """Peak resident memory of this process so far, in MiB (a measurement, not a limit)."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024  # macOS: bytes, Linux: KiB


def _sql_path(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _columns_literal(types: dict[str, str]) -> str:
    return "{" + ", ".join(f"{name}: '{dtype}'" for name, dtype in types.items()) + "}"


def _connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    return con


def _create_table(con, table: str, types: dict[str, str]) -> None:
    columns = ", ".join(f"{name} {dtype}" for name, dtype in types.items())
    con.execute(f"CREATE TEMP TABLE {table} ({columns})")


def _append_jsonl(con, table: str, path: Path, types: dict[str, str]) -> None:
    if path.stat().st_size:  # an empty file has nothing to read
        con.execute(
            f"INSERT INTO {table} SELECT * FROM read_json({_sql_path(path)}, "
            f"format = 'newline_delimited', columns = {_columns_literal(types)})"
        )


def write_staging(
    result: StagingResult | Iterable[StagingResult], staging_root: Path, contract_path: Path
) -> StagingWrite:
    """Write one source file's staged rows: a whole result, or its chunks.

    Chunks (ADR 0017) are loaded into DuckDB one at a time, so Python only
    ever holds one chunk; DuckDB keeps the rows compactly and spills to disk
    beyond its memory limit. The month split and Parquet writing happen once,
    at the end, ordered by record number: the files are byte-identical
    whatever the chunk size.
    """
    started = time.perf_counter()
    chunks = iter([result] if isinstance(result, StagingResult) else result)
    first = next(chunks)
    ingestion_id, file_sha256 = first.ingestion_id, first.source_file_sha256
    sha16 = file_sha256[:16]
    part_name = f"part-{sha16}.parquet"
    sales_root = staging_root / "sales_lines"
    rejected_root = staging_root / "rejected_lines"
    tmp_dir = staging_root / "_tmp" / f"{sha16}-{os.getpid()}"
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)

    sales_types = contract_column_types(contract_path)
    written: list[str] = []
    removed: list[str] = []
    partitions: dict[str, int] = {}
    accepted = rejected = chunk_count = 0
    reasons: Counter[str] = Counter()
    flags: Counter[str] = Counter()
    try:
        con = _connect()
        try:
            _create_table(con, "accepted", sales_types)
            _create_table(con, "rejected", REJECTED_COLUMNS)
            all_chunks = itertools.chain([first], chunks)
            del first  # only the chain refers to it now, so it's freed once processed
            for chunk in all_chunks:
                if (chunk.ingestion_id, chunk.source_file_sha256) != (ingestion_id, file_sha256):
                    raise ValueError("all chunks must come from the same source file")
                # Typed hand-off: decimals as text, so nothing passes through float.
                write_preview(chunk, tmp_dir)
                _append_jsonl(con, "accepted", tmp_dir / "accepted.jsonl", sales_types)
                _append_jsonl(con, "rejected", tmp_dir / "rejected.jsonl", REJECTED_COLUMNS)
                accepted += len(chunk.accepted)
                rejected += len(chunk.rejected)
                reasons.update(chunk.reason_counts())
                flags.update(chunk.flag_counts())
                chunk_count += 1
                del chunk  # let the chunk's Python objects go before the next one is built

            months = con.execute(
                "SELECT strftime(invoice_date_local, '%Y-%m') AS m, count(*) "
                "FROM accepted GROUP BY m ORDER BY m"
            ).fetchall()
            for month, rows in months:
                if not MONTH_RE.match(month):  # defensive: never build a path from odd text
                    raise ValueError(f"unexpected month value {month!r}")
                tmp_file = tmp_dir / f"{month}.parquet"
                con.execute(
                    f"COPY (SELECT * FROM accepted "
                    f"WHERE strftime(invoice_date_local, '%Y-%m') = '{month}' "
                    f"ORDER BY source_record_number) "
                    f"TO {_sql_path(tmp_file)} (FORMAT parquet, COMPRESSION zstd)"
                )
                final = sales_root / f"invoice_month={month}" / part_name
                final.parent.mkdir(parents=True, exist_ok=True)
                os.replace(tmp_file, final)  # atomic per file
                written.append(str(final.relative_to(staging_root)))
                partitions[month] = rows

            # Always written, even with zero rows: "this file was checked and
            # had no rejects" is a fact worth storing, and readers (dbt's
            # source) need at least one file to match. Before Milestone 10 an
            # empty part was deleted, so a pipeline that had never seen a
            # reject failed `dbt build` (found by the benchmark's clean data).
            rejected_file = rejected_root / part_name
            tmp_file = tmp_dir / "rejected.parquet"
            con.execute(
                f"COPY (SELECT * FROM rejected ORDER BY source_record_number) "
                f"TO {_sql_path(tmp_file)} (FORMAT parquet, COMPRESSION zstd)"
            )
            rejected_root.mkdir(parents=True, exist_ok=True)
            os.replace(tmp_file, rejected_file)
            written.append(str(rejected_file.relative_to(staging_root)))
        finally:
            con.close()

        # Remove this source's parts in months it no longer produces.
        for stale in sorted(sales_root.glob(f"invoice_month=*/{part_name}")):
            relative = str(stale.relative_to(staging_root))
            if relative not in written:
                stale.unlink()
                removed.append(relative)
                if not any(stale.parent.iterdir()):
                    stale.parent.rmdir()
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    outcome = StagingWrite(
        ingestion_id=ingestion_id,
        source_file_sha256=file_sha256,
        accepted=accepted,
        rejected=rejected,
        partitions=partitions,
        files_written=written,
        files_removed=removed,
        elapsed_seconds=round(time.perf_counter() - started, 4),
        peak_rss_mb=round(peak_rss_mb(), 1),
        chunks=chunk_count,
        reject_reasons=dict(sorted(reasons.items())),
        flags=dict(sorted(flags.items())),
    )
    _append_log(staging_root, outcome)
    return outcome


def _append_log(staging_root: Path, outcome: StagingWrite) -> None:
    entry: dict[str, Any] = {"staged_at_utc": datetime.now(UTC).isoformat(), **outcome.__dict__}
    staging_root.mkdir(parents=True, exist_ok=True)
    with (staging_root / "staging_log.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def staged_ingestions(staging_root: Path) -> set[str]:
    """Ingestion IDs already staged, according to the staging log.

    File-level incremental staging: a raw file is immutable (content-addressed),
    so once staged it never needs staging again, unless the staging rules
    change. Then `stage --all` re-stages everything.
    """
    log = staging_root / "staging_log.jsonl"
    if not log.exists():
        return set()
    with log.open(encoding="utf-8") as handle:
        return {json.loads(line)["ingestion_id"] for line in handle if line.strip()}


def stage_pending(
    raw_root: Path, staging_root: Path, contract_path: Path, chunk_rows: int | None = None
) -> list[StagingWrite]:
    """Stage every accepted sales file not staged yet (file-level incremental), in chunks."""
    from retail_warehouse.stage import DEFAULT_CHUNK_ROWS, StagingContract, accepted_ingestions, stage_ingestion_chunks

    contract = StagingContract.load(contract_path)
    done = staged_ingestions(staging_root)
    return [
        write_staging(
            stage_ingestion_chunks(raw_root, ingestion_id, contract, chunk_rows or DEFAULT_CHUNK_ROWS),
            staging_root, contract_path,
        )
        for ingestion_id in accepted_ingestions(raw_root)
        if ingestion_id not in done
    ]


def sales_lines_sql(staging_root: Path) -> str:
    """A DuckDB table expression over all staged sales lines (with invoice_month)."""
    pattern = staging_root / "sales_lines" / "invoice_month=*" / "*.parquet"
    return (
        f"read_parquet({_sql_path(pattern)}, hive_partitioning = true, "
        f"hive_types = {{'invoice_month': VARCHAR}})"
    )


def rejected_lines_sql(staging_root: Path) -> str:
    return f"read_parquet({_sql_path(staging_root / 'rejected_lines' / '*.parquet')})"
