"""Current sales lines: the latest version of every invoice, refreshed incrementally.

Staging keeps every version of every file. ``current`` keeps one version of
each invoice: the one from the newest accepted raw file that mentions it.

    data/current/sales_lines/invoice_month=YYYY-MM/data.parquet
    data/current/_state.json          watermark, processed files, pending backfill
    data/current/refresh_log.jsonl    one line per refresh

Supersede rule (ADR 0008): a delivery that mentions an invoice re-sends the
whole invoice. The published version is the newest *valid* one: the newest
file (manifest order, not file timestamps) whose lines for that invoice were
all accepted. Matching single lines by ``line_key`` can't express a deleted
line, so line keys are used only to *describe* corrections.

If a newer version has a rejected line, the last valid version stays
published and the invoice is listed as an *unresolved correction* until a
newer valid version arrives. Recomputed from the data on every run.

Three refresh modes:

- **full**: rebuild every month. Used on the first run and on request.
- **incremental**: only when new staged files exist (or a file used before
  has been retracted: then a full rebuild, ADR 0018). Rebuild months from
  ``watermark - lookback_days`` (rounded down to the start of its month)
  onward. Changes the new files make in OLDER months are not rebuilt. They are
  recorded as *pending backfill*, so the limit of the watermark is visible
  instead of silent.
- **backfill**: rebuild an explicit, bounded range of months, and clear their
  pending entries. Watermark and processed files are untouched.

Crash safety: month files are written first (temp file + atomic rename), the
state last. If a run dies in between, the next run redoes the same work and
produces the same bytes: at-least-once processing + idempotent writes.
"""

from __future__ import annotations

import json
import os
import shutil
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from retail_warehouse.ingest import Manifest
from retail_warehouse.staging_store import (
    MONTH_RE,
    _connect,
    _sql_path,
    peak_rss_mb,
    rejected_lines_sql,
    sales_lines_sql,
)

DEFAULT_LOOKBACK_DAYS = 7
MAX_BACKFILL_MONTHS = 24  # a backfill is bounded; rebuilding everything is `--full`
STATE_FORMAT_VERSION = 2  # 2 added unresolved_corrections; 1 is still readable
INVOICE_PATTERN = "[CA]?[0-9]{6}"
# Columns compared when describing what a correction changed on a line.
COMPARED_COLUMNS = (
    "quantity", "unit_price", "invoice_ts_local", "customer_id", "description", "country", "stock_code",
)


class RefreshError(RuntimeError):
    """The refresh can't run (nothing staged, bad arguments, unknown files...)."""


@dataclass
class RefreshState:
    watermark_date: str | None = None
    lookback_days: int = DEFAULT_LOOKBACK_DAYS
    processed_files: list[str] = field(default_factory=list)  # source_file_sha256, manifest order
    pending_backfill: dict[str, dict[str, int]] = field(default_factory=dict)
    unresolved_corrections: list[dict[str, Any]] = field(default_factory=list)
    updated_at_utc: str | None = None

    @staticmethod
    def path(current_root: Path) -> Path:
        return current_root / "_state.json"

    @classmethod
    def load(cls, current_root: Path) -> RefreshState | None:
        path = cls.path(current_root)
        if not path.exists():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("state_format_version") not in {1, STATE_FORMAT_VERSION}:
            raise RefreshError(f"{path}: unsupported state format {data.get('state_format_version')!r}")
        data.pop("state_format_version")
        return cls(**data)

    def save(self, current_root: Path) -> None:
        current_root.mkdir(parents=True, exist_ok=True)
        path = self.path(current_root)
        tmp = path.with_suffix(".json.tmp")
        body = {"state_format_version": STATE_FORMAT_VERSION, **asdict(self)}
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(body, indent=2, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)


@dataclass
class RefreshResult:
    mode: str  # full | incremental | backfill | up_to_date
    new_ingestions: list[str]
    watermark_before: str | None
    watermark_after: str | None
    window_start: str | None
    months_rebuilt: dict[str, int]
    months_removed: list[str]
    pending_backfill: dict[str, dict[str, int]]
    corrections: list[dict[str, Any]]
    unresolved_corrections: list[dict[str, Any]] = field(default_factory=list)
    elapsed_seconds: float = 0.0
    peak_rss_mb: float = 0.0


def current_lines_sql(current_root: Path) -> str:
    pattern = current_root / "sales_lines" / "invoice_month=*" / "data.parquet"
    return (
        f"read_parquet({_sql_path(pattern)}, hive_partitioning = true, "
        f"hive_types = {{'invoice_month': VARCHAR}})"
    )


def _months_on_disk(current_root: Path) -> set[str]:
    return {
        p.parent.name.removeprefix("invoice_month=")
        for p in (current_root / "sales_lines").glob("invoice_month=*/data.parquet")
    }


def _register_inputs(
    con: duckdb.DuckDBPyConnection, staging_root: Path, raw_root: Path
) -> list[tuple[str, str]]:
    """Create the views every refresh needs. Return staged files as
    (sha256, ingestion_id) in manifest order.

    staged           every staged sales line (all versions)
    invoice_versions (invoice_no, file, has_rejects), from accepted AND rejected lines
    invoice_owner    the newest VALID file per invoice (no rejected lines)
    current_lines    staged lines that belong to their invoice's owner
    """
    if not any((staging_root / "sales_lines").glob("invoice_month=*/*.parquet")):
        raise RefreshError("nothing staged yet; run `stage` first")

    accepted = [
        (r["sha256"], r["ingestion_id"], r["ingested_at_utc"])
        for r in Manifest(raw_root / "manifest.jsonl").records()
        if r["status"] == "accepted" and r["contract"] == "online_retail_raw"
    ]
    con.execute(
        "CREATE TEMP TABLE file_order (source_file_sha256 VARCHAR, ingestion_id VARCHAR, "
        "file_rank INTEGER, ingested_at_utc VARCHAR)"
    )
    if accepted:
        con.executemany(
            "INSERT INTO file_order VALUES (?, ?, ?, ?)",
            [(sha, iid, rank, at) for rank, (sha, iid, at) in enumerate(accepted)],
        )
    con.execute(f"CREATE TEMP VIEW staged AS SELECT * FROM {sales_lines_sql(staging_root)}")

    if any((staging_root / "rejected_lines").glob("*.parquet")):
        # A rejected line still says "this file re-sent this invoice", so that
        # version is incomplete and can't be published.
        con.execute(
            f"CREATE TEMP VIEW rejected AS "
            f"SELECT split_part(line_key, '|', 1) AS invoice_no, * "
            f"FROM {rejected_lines_sql(staging_root)} "
            f"WHERE regexp_full_match(split_part(line_key, '|', 1), '{INVOICE_PATTERN}')"
        )
    else:
        con.execute(
            "CREATE TEMP VIEW rejected AS SELECT NULL::VARCHAR AS invoice_no, "
            "NULL::VARCHAR AS source_file_sha256, NULL::INTEGER AS source_record_number, "
            "NULL::VARCHAR[] AS reasons WHERE false"
        )
    con.execute(
        "CREATE TEMP TABLE invoice_versions AS "
        "SELECT invoice_no, source_file_sha256, bool_or(is_rejected) AS has_rejects FROM ("
        "  SELECT invoice_no, source_file_sha256, false AS is_rejected FROM staged"
        "  UNION ALL SELECT invoice_no, source_file_sha256, true FROM rejected"
        ") GROUP BY ALL"
    )
    unknown = con.execute(
        "SELECT DISTINCT source_file_sha256 FROM invoice_versions "
        "ANTI JOIN file_order USING (source_file_sha256)"
    ).fetchall()
    if unknown:
        raise RefreshError(
            f"staged files not accepted in the manifest: {', '.join(s[:16] for (s,) in unknown)}"
        )
    con.execute(
        "CREATE TEMP TABLE invoice_owner AS "
        "SELECT v.invoice_no, "
        "  arg_max(v.source_file_sha256, f.file_rank) FILTER (WHERE NOT v.has_rejects) AS owner_sha256 "
        "FROM invoice_versions v JOIN file_order f USING (source_file_sha256) GROUP BY v.invoice_no"
    )
    con.execute(
        "CREATE TEMP VIEW current_lines AS SELECT s.* FROM staged s "
        "JOIN invoice_owner o ON s.invoice_no = o.invoice_no AND s.source_file_sha256 = o.owner_sha256"
    )
    return con.execute(
        "SELECT f.source_file_sha256, f.ingestion_id FROM file_order f "
        "SEMI JOIN invoice_versions v USING (source_file_sha256) ORDER BY f.file_rank"
    ).fetchall()


def _register_changes(con: duckdb.DuckDBPyConnection, new_files: list[str]) -> None:
    """changed_invoices: invoices whose owner is a new file, with the version
    that is currently published (the newest valid, already processed file)."""
    con.execute("CREATE TEMP TABLE new_files (source_file_sha256 VARCHAR)")
    if new_files:
        con.executemany("INSERT INTO new_files VALUES (?)", [(s,) for s in new_files])
    con.execute(
        "CREATE TEMP TABLE changed_invoices AS "
        "SELECT o.invoice_no, o.owner_sha256, "
        "  arg_max(v.source_file_sha256, f.file_rank) FILTER ("
        "    WHERE NOT v.has_rejects"  # only a valid version was ever published
        "      AND v.source_file_sha256 NOT IN (SELECT source_file_sha256 FROM new_files)"
        "  ) AS previous_sha256 "
        "FROM invoice_owner o "
        "JOIN invoice_versions v USING (invoice_no) "
        "JOIN file_order f USING (source_file_sha256) "
        "WHERE o.owner_sha256 IN (SELECT source_file_sha256 FROM new_files) "
        "GROUP BY o.invoice_no, o.owner_sha256"
    )


def _affected_months(con: duckdb.DuckDBPyConnection) -> list[tuple[str, int, int]]:
    """(month, new rows, superseded rows) for every month the new files touch."""
    return con.execute(
        "SELECT s.invoice_month, "
        "  count(*) FILTER (WHERE s.source_file_sha256 = c.owner_sha256), "
        "  count(*) FILTER (WHERE s.source_file_sha256 = c.previous_sha256) "
        "FROM staged s JOIN changed_invoices c USING (invoice_no) "
        "WHERE s.source_file_sha256 = c.owner_sha256 OR s.source_file_sha256 = c.previous_sha256 "
        "GROUP BY 1 ORDER BY 1"
    ).fetchall()


def _corrections(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Line-level description of each corrected invoice: added, removed, changed."""
    differs = " OR ".join(f"o.{c} IS DISTINCT FROM n.{c}" for c in COMPARED_COLUMNS)
    rows = con.execute(
        f"""
        WITH old AS (
            SELECT s.* FROM staged s JOIN changed_invoices c
              ON s.invoice_no = c.invoice_no AND s.source_file_sha256 = c.previous_sha256
        ), new AS (
            SELECT s.* FROM staged s JOIN changed_invoices c
              ON s.invoice_no = c.invoice_no AND s.source_file_sha256 = c.owner_sha256
            WHERE c.previous_sha256 IS NOT NULL
        )
        SELECT coalesce(n.invoice_no, o.invoice_no), coalesce(n.line_key, o.line_key),
               coalesce(n.invoice_month, o.invoice_month),
               CASE WHEN o.line_key IS NULL THEN 'added'
                    WHEN n.line_key IS NULL THEN 'removed' ELSE 'changed' END,
               o.quantity, n.quantity, o.line_amount, n.line_amount
        FROM new n FULL OUTER JOIN old o ON n.line_key = o.line_key
        WHERE o.line_key IS NULL OR n.line_key IS NULL OR {differs}
        ORDER BY 1, 2
        """
    ).fetchall()
    return [
        {
            "invoice_no": invoice, "line_key": key, "invoice_month": month, "change": change,
            "old_quantity": old_q, "new_quantity": new_q,
            "old_amount": None if old_a is None else str(old_a),
            "new_amount": None if new_a is None else str(new_a),
        }
        for invoice, key, month, change, old_q, new_q, old_a, new_a in rows
    ]


def _unresolved_corrections(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Invoices whose newest version has a rejected line while an older valid
    version is still published. Invoices with no valid version at all are
    plain rejects (already in rejected_lines), not corrections."""
    rows = con.execute(
        """
        WITH newest_invalid AS (
            SELECT o.invoice_no, o.owner_sha256,
                   arg_max(v.source_file_sha256, f.file_rank) AS rejected_sha256
            FROM invoice_owner o
            JOIN invoice_versions v USING (invoice_no)
            JOIN file_order f USING (source_file_sha256)
            JOIN file_order owner ON owner.source_file_sha256 = o.owner_sha256
            WHERE v.has_rejects AND f.file_rank > owner.file_rank
            GROUP BY ALL
        ), published AS (
            SELECT invoice_no, any_value(invoice_month) AS invoice_month,
                   count(*) AS lines, sum(line_amount) AS amount
            FROM current_lines GROUP BY 1
        ), reasons AS (
            SELECT n.invoice_no,
                   list(r.source_record_number ORDER BY r.source_record_number) AS records,
                   list_sort(list_distinct(flatten(list(r.reasons)))) AS reasons
            FROM newest_invalid n JOIN rejected r
              ON r.invoice_no = n.invoice_no AND r.source_file_sha256 = n.rejected_sha256
            GROUP BY 1
        )
        SELECT n.invoice_no, p.invoice_month, p.lines, p.amount,
               pf.ingestion_id, rf.ingestion_id, rf.ingested_at_utc, r.records, r.reasons
        FROM newest_invalid n
        JOIN published p USING (invoice_no)
        JOIN file_order pf ON pf.source_file_sha256 = n.owner_sha256
        JOIN file_order rf ON rf.source_file_sha256 = n.rejected_sha256
        JOIN reasons r USING (invoice_no)
        ORDER BY 1
        """
    ).fetchall()
    return [
        {
            "invoice_no": invoice, "invoice_month": month,
            "published_lines": lines, "published_amount": str(amount),
            "published_ingestion_id": published_id,
            "rejected_ingestion_id": rejected_id, "rejected_arrived_at_utc": arrived,
            "rejected_record_numbers": records, "reasons": reasons,
        }
        for invoice, month, lines, amount, published_id, rejected_id, arrived, records, reasons in rows
    ]


def _rebuild(
    con: duckdb.DuckDBPyConnection, current_root: Path, months: list[str]
) -> tuple[dict[str, int], list[str]]:
    """Rewrite each month's file from current_lines; delete months now empty."""
    sales_root = current_root / "sales_lines"
    counts = dict(con.execute("SELECT invoice_month, count(*) FROM current_lines GROUP BY 1").fetchall())
    tmp_dir = current_root / "_tmp" / f"refresh-{os.getpid()}"
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)
    rebuilt: dict[str, int] = {}
    removed: list[str] = []
    try:
        for month in months:
            if not MONTH_RE.match(month):  # defensive: never build a path from odd text
                raise ValueError(f"unexpected month value {month!r}")
            final = sales_root / f"invoice_month={month}" / "data.parquet"
            if counts.get(month):
                tmp_file = tmp_dir / f"{month}.parquet"
                # A fixed order (no timestamps in the file) makes output byte-identical.
                con.execute(
                    f"COPY (SELECT * EXCLUDE (invoice_month) FROM current_lines "
                    f"WHERE invoice_month = '{month}' "
                    f"ORDER BY invoice_ts_local, invoice_no, source_record_number) "
                    f"TO {_sql_path(tmp_file)} (FORMAT parquet, COMPRESSION zstd)"
                )
                final.parent.mkdir(parents=True, exist_ok=True)
                os.replace(tmp_file, final)
                rebuilt[month] = counts[month]
            elif final.exists():
                final.unlink()
                if not any(final.parent.iterdir()):
                    final.parent.rmdir()
                removed.append(month)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return rebuilt, removed


def parse_backfill_range(start: str, end: str) -> tuple[str, str]:
    for value in (start, end):
        if not MONTH_RE.match(value) or not 1 <= int(value[5:]) <= 12:
            raise RefreshError(f"backfill months must look like YYYY-MM, got {value!r}")
    if start > end:
        raise RefreshError(f"backfill range is backwards: {start} > {end}")
    span = (int(end[:4]) - int(start[:4])) * 12 + int(end[5:]) - int(start[5:]) + 1
    if span > MAX_BACKFILL_MONTHS:
        raise RefreshError(
            f"backfill spans {span} months (limit {MAX_BACKFILL_MONTHS}); use --full to rebuild everything"
        )
    return start, end


def refresh_current(
    staging_root: Path,
    current_root: Path,
    raw_root: Path,
    *,
    mode: str = "incremental",
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    backfill: tuple[str, str] | None = None,
) -> RefreshResult:
    if mode not in {"incremental", "full", "backfill"}:
        raise RefreshError(f"unknown mode {mode!r}")
    if lookback_days < 0:
        raise RefreshError("lookback_days must be 0 or more")
    if mode == "backfill" and backfill is None:
        raise RefreshError("backfill needs a month range")
    started = time.perf_counter()
    state = RefreshState.load(current_root)
    if mode == "backfill" and state is None:
        raise RefreshError("no current layer yet; run a full refresh before a backfill")
    if mode == "incremental" and state is None:
        mode = "full"  # first run: there is no watermark to be incremental from

    con = _connect()
    try:
        staged_files = _register_inputs(con, staging_root, raw_root)
        processed = set(state.processed_files) if state else set()
        new_files = [sha for sha, _ in staged_files if sha not in processed]
        new_ingestions = [iid for sha, iid in staged_files if sha not in processed]
        # A file this layer already used is gone (retracted, ADR 0018): its rows
        # may sit in any month, so the watermark can't scope the fix. Rebuild.
        if mode == "incremental" and processed - {sha for sha, _ in staged_files}:
            mode = "full"
        _register_changes(con, new_files if mode != "backfill" else [])

        all_months = sorted(
            {m for (m,) in con.execute("SELECT DISTINCT invoice_month FROM current_lines").fetchall()}
            | _months_on_disk(current_root)
        )
        watermark_before = state.watermark_date if state else None
        pending = {m: dict(v) for m, v in (state.pending_backfill if state else {}).items()}
        window_start: str | None = None
        corrections: list[dict[str, Any]] = []

        if mode == "full":
            months, pending = all_months, {}
            corrections = _corrections(con) if state else []
        elif mode == "backfill":
            low, high = backfill  # type: ignore[misc]
            months = [m for m in all_months if low <= m <= high]
            pending = {m: v for m, v in pending.items() if not low <= m <= high}
            new_ingestions = []
        elif not new_files:
            mode, months = "up_to_date", []
        else:
            start = date.fromisoformat(watermark_before) - timedelta(days=lookback_days)  # type: ignore[arg-type]
            window_start = start.isoformat()
            window_month = start.strftime("%Y-%m")
            months = [m for m in all_months if m >= window_month]
            corrections = _corrections(con)
            for month, new_rows, superseded_rows in _affected_months(con):
                if month < window_month:  # the watermark can't see this month: record it
                    entry = pending.setdefault(month, {"new_rows": 0, "superseded_rows": 0})
                    entry["new_rows"] += new_rows
                    entry["superseded_rows"] += superseded_rows

        months_rebuilt, months_removed = _rebuild(con, current_root, months)
        unresolved = _unresolved_corrections(con)

        if mode in {"full", "incremental"}:
            (latest,) = con.execute("SELECT max(invoice_date_local) FROM current_lines").fetchone()
            candidates = [d for d in (watermark_before, latest and latest.isoformat()) if d]
            # The watermark never moves backward, even if a correction moves
            # the newest invoice to an earlier date.
            watermark_after = max(candidates) if candidates else None
            processed_files = [sha for sha, _ in staged_files]
        else:
            watermark_after = watermark_before
            processed_files = state.processed_files if state else []
    finally:
        con.close()

    pending = dict(sorted(pending.items()))
    if mode != "up_to_date":
        RefreshState(
            watermark_date=watermark_after,
            lookback_days=lookback_days if mode != "backfill" else state.lookback_days,  # type: ignore[union-attr]
            processed_files=processed_files,
            pending_backfill=pending,
            unresolved_corrections=unresolved,
            updated_at_utc=datetime.now(UTC).isoformat(),
        ).save(current_root)

    result = RefreshResult(
        mode=mode,
        new_ingestions=new_ingestions if mode in {"full", "incremental"} else [],
        watermark_before=watermark_before,
        watermark_after=watermark_after,
        window_start=window_start,
        months_rebuilt=months_rebuilt,
        months_removed=months_removed,
        pending_backfill=pending,
        corrections=corrections,
        unresolved_corrections=unresolved,
        elapsed_seconds=round(time.perf_counter() - started, 4),
        peak_rss_mb=round(peak_rss_mb(), 1),
    )
    if mode != "up_to_date":
        _append_log(current_root, result, lookback_days, backfill)
    return result


def _append_log(
    current_root: Path, result: RefreshResult, lookback_days: int, backfill: tuple[str, str] | None
) -> None:
    entry = {
        "refreshed_at_utc": datetime.now(UTC).isoformat(),
        "lookback_days": lookback_days,
        "backfill_range": list(backfill) if backfill else None,
        **asdict(result),
    }
    with (current_root / "refresh_log.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def verify_current(staging_root: Path, current_root: Path, raw_root: Path) -> list[dict[str, Any]]:
    """Compare the published current layer with a full rebuild computed in
    memory. Return one entry per month that differs (empty list = identical)."""
    con = _connect()
    try:
        _register_inputs(con, staging_root, raw_root)
        if _months_on_disk(current_root):
            con.execute(f"CREATE TEMP VIEW published AS SELECT * FROM {current_lines_sql(current_root)}")
        else:
            con.execute("CREATE TEMP VIEW published AS SELECT * FROM current_lines WHERE false")
        rows = con.execute(
            """
            WITH missing AS (SELECT * FROM current_lines EXCEPT ALL SELECT * FROM published),
                 extra   AS (SELECT * FROM published EXCEPT ALL SELECT * FROM current_lines),
                 expected AS (SELECT invoice_month, count(*) AS n, sum(line_amount) AS amount
                              FROM current_lines GROUP BY 1),
                 actual   AS (SELECT invoice_month, count(*) AS n, sum(line_amount) AS amount
                              FROM published GROUP BY 1),
                 diffs AS (SELECT invoice_month, count(*) FILTER (WHERE side = 'missing') AS missing,
                                  count(*) FILTER (WHERE side = 'extra') AS extra
                           FROM (SELECT invoice_month, 'missing' AS side FROM missing
                                 UNION ALL SELECT invoice_month, 'extra' FROM extra)
                           GROUP BY 1)
            SELECT d.invoice_month, coalesce(e.n, 0), coalesce(a.n, 0),
                   coalesce(e.amount, 0), coalesce(a.amount, 0), d.missing, d.extra
            FROM diffs d
            LEFT JOIN expected e USING (invoice_month)
            LEFT JOIN actual a USING (invoice_month)
            ORDER BY 1
            """
        ).fetchall()
    finally:
        con.close()
    return [
        {
            "invoice_month": month, "expected_rows": exp_n, "published_rows": pub_n,
            "expected_amount": exp_a, "published_amount": pub_a,
            "missing_rows": missing, "extra_rows": extra,
        }
        for month, exp_n, pub_n, exp_a, pub_a, missing, extra in rows
    ]
