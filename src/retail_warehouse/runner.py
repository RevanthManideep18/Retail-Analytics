"""Pipeline runner: every stage in order, one run ID, retries, safe publish.

    python -m retail_warehouse run          run the whole pipeline once
    python -m retail_warehouse runs         list recent runs
    python -m retail_warehouse run-status   stages of the latest (or a given) run

Stages, in order (a failure skips the rest):

    ingest          every file in data/inbox/<source>/ → raw layer, then moved to _ingested/
    stage           accepted sales files not staged yet → Parquet
    refresh_current current layer, rebuilt in FULL by default (ADR 0015); --incremental
                    uses the watermark (pending backfill → needs attention)
    dbt_build       dbt build into a CANDIDATE database, in a separate process
    reconcile       raw → … → candidate marts; any unexplained difference fails the run;
                    unclassified stock codes → needs attention (fail above 1% of net sales)
    restatement_check  candidate vs published, month by month: a PAST month whose totals
                    changed is a notice (needs attention), with before and after
    schema_check    candidate vs published columns; breaking mart changes block publishing
    publish         atomic swap: candidate → data/warehouse/retail.duckdb (previous kept)
    report          reports/retail_report.md from the published warehouse

Readers of the published warehouse only ever see a complete, reconciled
build: a failed run leaves the last good one in place.

Run records live in data/runs/: <run_id>/run.json (rewritten after every
stage, so a running run is visible), runs.jsonl (one line per finished run),
metrics.jsonl (one line per stage), schema_changes.jsonl.
"""

from __future__ import annotations

import json
import os
import resource
import secrets
import shutil
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from retail_warehouse.current import RefreshError, refresh_current
from retail_warehouse.ingest import IngestionError, Manifest, ingest_file, retract
from retail_warehouse.reconcile import reconcile
from retail_warehouse.report import write_report
from retail_warehouse.stage import StagingError
from retail_warehouse.staging_store import peak_rss_mb, stage_pending

STAGES = ["ingest", "stage", "refresh_current", "dbt_build", "reconcile", "restatement_check", "schema_check",
          "publish", "report"]
DEFAULT_SETTLE_SECONDS = 60  # an inbox file changed more recently than this may still be arriving
KEEP_FAILED_CANDIDATES = 3   # newest failed candidates kept for debugging; older ones are deleted
PUBLIC_SCHEMA = "main_marts"  # what people query: breaking changes here block publishing
CHECKED_SCHEMAS = ("main_staging", "main_warehouse", "main_marts")


class TransientError(RuntimeError):
    """Worth retrying: the same step may succeed a moment later (a lock, a timeout)."""


class StageFailed(RuntimeError):
    """Not worth retrying: the same inputs will fail the same way (a test, a contract)."""


class RunLocked(RuntimeError):
    """Another run is in progress."""


# Exceptions that mean "try again" when raised by our own code or libraries.
TRANSIENT = (TransientError, TimeoutError, BlockingIOError, InterruptedError)


@dataclass
class Paths:
    inbox: Path
    raw: Path
    staging: Path
    current: Path
    warehouse: Path  # the published database
    runs: Path
    report: Path
    contracts: Path
    staging_contract: Path

    @property
    def previous(self) -> Path:
        return self.warehouse.with_name(self.warehouse.stem + ".previous.duckdb")

    def candidate(self, run_id: str) -> Path:
        return self.warehouse.parent / "candidates" / f"{run_id}.duckdb"


@dataclass
class StageRecord:
    name: str
    status: str = "pending"  # pending | running | succeeded | failed | skipped
    attempts: int = 0
    started_at: str | None = None
    seconds: float | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


@dataclass
class RunRecord:
    run_id: str
    status: str = "running"  # running | succeeded | needs_attention | failed
    started_at: str = ""
    ended_at: str | None = None
    seconds: float | None = None
    stages: list[StageRecord] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)
    pruned_candidates: list[str] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        return {"succeeded": 0, "needs_attention": 3}.get(self.status, 1)


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _append_jsonl(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(data, default=str, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


class RunLock:
    """data/runs/.lock holds the PID of the running run. A lock whose process
    is gone (a crashed run) is stale and taken over."""

    def __init__(self, path: Path, run_id: str):
        self.path, self.run_id = path, run_id
        self.took_over: dict[str, Any] | None = None  # the stale holder, if any

    def __enter__(self) -> RunLock:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)  # atomic: only one winner
            except FileExistsError:
                holder = json.loads(self.path.read_text(encoding="utf-8") or "{}")
                if _process_alive(holder.get("pid")):
                    raise RunLocked(f"run {holder.get('run_id')} (pid {holder.get('pid')}) is still running")
                self.path.unlink(missing_ok=True)  # stale: its process is gone
                self.took_over = holder
                continue
            with os.fdopen(fd, "w") as handle:
                json.dump({"pid": os.getpid(), "run_id": self.run_id, "started_at": _now()}, handle)
            return self
        raise RunLocked(f"could not take {self.path}")

    def __exit__(self, *exc) -> None:
        self.path.unlink(missing_ok=True)


def _process_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)  # signal 0: "does it exist?"
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by someone else
    return True


class Runner:
    def __init__(
        self,
        paths: Paths,
        *,
        max_attempts: int = 3,
        backoff_seconds: float = 1.0,
        allow_schema_change: bool = False,
        refresh_mode: str = "full",
        lookback_days: int = 7,
        sleep: Callable[[float], None] = time.sleep,
        settle_seconds: float = DEFAULT_SETTLE_SECONDS,
        keep_failed_candidates: int = KEEP_FAILED_CANDIDATES,
    ):
        # Absolute paths: dbt resolves a relative --target-path against ITS
        # project folder, not ours (found running with --runs-root data/uci/runs).
        self.paths = Paths(**{k: Path(v).resolve() for k, v in vars(paths).items()})
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self.allow_schema_change = allow_schema_change
        if refresh_mode not in {"full", "incremental"}:
            raise ValueError(f"refresh_mode must be 'full' or 'incremental', not {refresh_mode!r}")
        # Full by default (ADR 0015): at our sizes a rebuild costs half a
        # second and needs no watermark; restatement_check replaces the
        # pending-backfill notice as the signal that past months changed.
        self.refresh_mode = refresh_mode
        self.lookback_days = lookback_days
        self.sleep = sleep
        self.settle_seconds = settle_seconds
        self.keep_failed_candidates = keep_failed_candidates

    # ── orchestration ──────────────────────────────────────────────────────
    def run(self) -> RunRecord:
        run_id = f"run_{datetime.now(UTC):%Y%m%dT%H%M%SZ}_{secrets.token_hex(2)}"
        record = RunRecord(run_id=run_id, started_at=_now(), stages=[StageRecord(n) for n in STAGES])
        self.run_dir = self.paths.runs / run_id
        started = time.perf_counter()
        with RunLock(self.paths.runs / ".lock", run_id) as lock:
            if lock.took_over:
                # A run died without cleaning up (killed, power cut): this run
                # repairs the state, but someone should find out why it died.
                stale = lock.took_over.get("run_id")
                record.notices.append(
                    f"took over the lock of {stale} (pid {lock.took_over.get('pid')}), which had stopped "
                    f"without finishing: see `run-status {stale}`"
                )
            self._save(record)
            failed = False
            for stage in record.stages:
                if failed:
                    stage.status = "skipped"
                    continue
                failed = not self._run_stage(record, stage)
                self._save(record)
            record.status = "failed" if failed else ("needs_attention" if record.notices else "succeeded")
            record.pruned_candidates = self._prune_candidates()
            record.ended_at = _now()
            record.seconds = round(time.perf_counter() - started, 3)
            self._save(record)
            self._finish(record)
        return record

    def _run_stage(self, record: RunRecord, stage: StageRecord) -> bool:
        handler = getattr(self, f"_stage_{stage.name}")
        stage.status, stage.started_at = "running", _now()
        self._save(record)
        t0 = time.perf_counter()
        while True:
            stage.attempts += 1
            try:
                stage.metrics = handler(record) or {}
            except TRANSIENT as error:
                if stage.attempts < self.max_attempts:
                    delay = self.backoff_seconds * 2 ** (stage.attempts - 1)  # 1 s, 2 s, 4 s …
                    stage.error = f"attempt {stage.attempts}: {error}; retrying in {delay:g}s"
                    self._save(record)
                    self.sleep(delay)
                    continue
                stage.status, stage.error = "failed", f"gave up after {stage.attempts} attempts: {error}"
            except (StageFailed, IngestionError, StagingError, RefreshError, duckdb.Error, OSError) as error:
                stage.status, stage.error = "failed", f"{type(error).__name__}: {error}"
            else:
                stage.status, stage.error = "succeeded", None
            break
        stage.seconds = round(time.perf_counter() - t0, 3)
        stage.metrics["peak_rss_mb"] = round(peak_rss_mb(), 1)
        return stage.status == "succeeded"

    def _prune_candidates(self) -> list[str]:
        """Delete all but the newest failed candidates (Milestone 9 review).

        A successful candidate becomes the warehouse; a failed one is kept for
        debugging. Without a limit, repeated failures fill the disk, which
        then makes every run fail: a self-inflicted outage.
        """
        folder = self.paths.warehouse.parent / "candidates"
        if not folder.exists():
            return []
        failed = sorted(folder.glob("*.duckdb"), key=lambda p: p.stat().st_mtime, reverse=True)
        pruned = []
        for old in failed[self.keep_failed_candidates:]:
            old.unlink(missing_ok=True)
            Path(str(old) + ".wal").unlink(missing_ok=True)
            pruned.append(old.name)
        return pruned

    def _save(self, record: RunRecord) -> None:
        _write_json(self.run_dir / "run.json", asdict(record))

    def _finish(self, record: RunRecord) -> None:
        _append_jsonl(self.paths.runs / "runs.jsonl", {
            "run_id": record.run_id, "status": record.status, "started_at": record.started_at,
            "seconds": record.seconds, "failed_stage": next(
                (s.name for s in record.stages if s.status == "failed"), None),
            "notices": len(record.notices),
            "pruned_candidates": len(record.pruned_candidates),
        })
        for s in record.stages:
            if s.status in {"succeeded", "failed"}:
                _append_jsonl(self.paths.runs / "metrics.jsonl", {
                    "run_id": record.run_id, "stage": s.name, "status": s.status,
                    "seconds": s.seconds, "attempts": s.attempts, **s.metrics,
                })

    # ── stages ─────────────────────────────────────────────────────────────
    def _stage_ingest(self, record: RunRecord) -> dict[str, Any]:
        counts: Counter[str] = Counter()
        if not self.paths.inbox.exists():
            return {"files": 0}
        for source_dir in sorted(p for p in self.paths.inbox.iterdir() if p.is_dir() and not p.name.startswith("_")):
            for path in sorted(source_dir.glob("*.csv")):
                # A file still being copied could be cut inside a number ("12"
                # read as "1": valid but wrong). Writers should copy to a temp
                # name and rename (only *.csv is read); as a second defence,
                # skip files changed in the last settle_seconds: the next run
                # picks them up (Milestone 9 review).
                if path.name.startswith("."):
                    continue
                if time.time() - path.stat().st_mtime < self.settle_seconds:
                    counts["still_arriving"] += 1
                    continue
                result = ingest_file(path, source_dir.name, self.paths.raw, self.paths.contracts)
                counts[result["status"]] += 1
                if result["status"] == "duplicate_ingestion" and result.get("duplicate_of") in self._retracted():
                    record.notices.append(
                        f"{path.name} is identical to retracted ingestion {result['duplicate_of']}: not used "
                        "(a retraction sticks; send corrected bytes instead)"
                    )
                if result["status"].startswith("rejected"):
                    record.notices.append(f"{path.name} was {result['status']} (stored in raw, not used)")
                    if result["schema_diff"]:
                        _append_jsonl(self.paths.runs / "schema_changes.jsonl", {
                            "run_id": record.run_id, "layer": "raw", "source": source_dir.name,
                            "file": path.name, "diff": result["schema_diff"],
                        })
                done = source_dir / "_ingested"
                done.mkdir(exist_ok=True)
                os.replace(path, done / f"{result['sha256'][:12]}_{path.name}")  # the raw layer has the bytes
        return {"files": sum(counts.values()), **counts}

    def _retracted(self) -> set[str]:
        return {r["retracts"] for r in Manifest(self.paths.raw / "manifest.jsonl").retractions()}

    def _stage_stage(self, record: RunRecord) -> dict[str, Any]:
        writes = stage_pending(self.paths.raw, self.paths.staging, self.paths.staging_contract)
        return {
            "files": len(writes),
            "accepted": sum(w.accepted for w in writes),
            "rejected": sum(w.rejected for w in writes),
        }

    def _stage_refresh_current(self, record: RunRecord) -> dict[str, Any]:
        result = refresh_current(
            self.paths.staging, self.paths.current, self.paths.raw,
            mode=self.refresh_mode, lookback_days=self.lookback_days,
        )
        if result.pending_backfill:
            record.notices.append("pending backfill: " + ", ".join(result.pending_backfill)
                                  + " (refresh-current --backfill-from/--backfill-to)")
        if result.unresolved_corrections:
            record.notices.append("unresolved corrections: "
                                  + ", ".join(u["invoice_no"] for u in result.unresolved_corrections))
        return {
            "mode": result.mode, "new_files": len(result.new_ingestions),
            "months_rebuilt": len(result.months_rebuilt), "watermark": result.watermark_after,
        }

    def _stage_dbt_build(self, record: RunRecord) -> dict[str, Any]:
        candidate = self.paths.candidate(record.run_id)
        candidate.parent.mkdir(parents=True, exist_ok=True)
        candidate.unlink(missing_ok=True)
        target = self.run_dir / "dbt_target"
        # A separate process: dbt's DuckDB connection is closed when it exits,
        # so the candidate file is complete (no open WAL) before we swap it in.
        command = [
            sys.executable, "-m", "retail_warehouse",
            "--raw-root", str(self.paths.raw), "--staging-root", str(self.paths.staging),
            "--current-root", str(self.paths.current), "--warehouse-path", str(candidate),
            "dbt", "build", "--target-path", str(target),
        ]
        log = self.run_dir / "dbt.log"
        with log.open("w", encoding="utf-8") as handle:
            completed = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT, check=False)
        results = self._dbt_results(target)
        metrics = {**results["counts"], "child_peak_rss_mb": round(_child_peak_rss_mb(), 1)}
        if completed.returncode != 0:
            text = log.read_text(encoding="utf-8", errors="replace")
            if "Could not set lock" in text or "Conflicting lock" in text:
                raise TransientError("the candidate database was locked by another process")
            failing = results["failing"] or ["see dbt.log"]
            raise StageFailed(f"dbt build failed: {', '.join(failing[:5])} (log: {log})")
        if Path(str(candidate) + ".wal").exists():
            raise StageFailed(f"{candidate}.wal still exists: the build didn't close cleanly")
        return metrics

    @staticmethod
    def _dbt_results(target: Path) -> dict[str, Any]:
        path = target / "run_results.json"
        if not path.exists():
            return {"counts": {}, "failing": []}
        results = json.loads(path.read_text(encoding="utf-8"))["results"]
        counts = Counter(r["status"] for r in results)
        failing = [r["unique_id"].split(".")[-1] for r in results if r["status"] in {"error", "fail"}]
        return {"counts": {f"dbt_{k}": v for k, v in sorted(counts.items())}, "failing": failing}

    def _stage_reconcile(self, record: RunRecord) -> dict[str, Any]:
        rec = reconcile(self.paths.raw, self.paths.staging, self.paths.current, self.paths.candidate(record.run_id))
        failed = [f"{c.name}: {c.detail}" for c in rec.checks if not c.ok]
        if failed:
            raise StageFailed("reconciliation failed: " + "; ".join(failed))
        record.notices.extend(rec.alerts)
        steps = {s.name.strip(): s for s in rec.steps}
        return {
            "checks_passed": len(rec.checks),
            "fact_rows": steps["= warehouse fact"].rows,
            "net_sales": str(steps["= mart net sales"].amount),
        }

    def _stage_restatement_check(self, record: RunRecord) -> dict[str, Any]:
        """Which PAST months would this publish change? (ADR 0015)

        A full rebuild restates history silently: a correction to last
        December changes December's published figures. Compare each month's
        exact totals in the candidate with the published build; a change in
        any month before the published build's latest month is a notice, with
        before and after. The latest month itself is still filling up.
        """
        if not _readable(self.paths.warehouse):
            return {"compared": False}
        published = _monthly_totals(self.paths.warehouse)
        if published is None:
            return {"compared": False}
        candidate = _monthly_totals(self.paths.candidate(record.run_id)) or {}
        latest = max(published, default=None)
        restated = []
        for month in sorted(set(published) | set(candidate)):
            if latest is None or month >= latest:
                continue
            before, after = published.get(month), candidate.get(month)
            if before != after:
                restated.append({"month": month,
                                 "net_sales_before": str(before[0]) if before else None,
                                 "net_sales_after": str(after[0]) if after else None,
                                 "all_lines_before": str(before[1]) if before else None,
                                 "all_lines_after": str(after[1]) if after else None})
        if restated:
            record.notices.append("past months restated: " + "; ".join(
                f"{r['month']} net sales £{r['net_sales_before']} → £{r['net_sales_after']}" for r in restated
            ) + " (tell the report owners; see restatements.jsonl)")
            _append_jsonl(self.paths.runs / "restatements.jsonl", {"run_id": record.run_id, "months": restated})
        return {"months_compared": len(set(published) & set(candidate)), "restated": len(restated)}

    def _stage_schema_check(self, record: RunRecord) -> dict[str, Any]:
        new = _columns(self.paths.candidate(record.run_id))
        if not self.paths.warehouse.exists():
            return {"first_publish": True, "columns": len(new)}
        try:
            old = _columns(self.paths.warehouse)
        except duckdb.Error as error:
            # The published file is broken (found by the Milestone 10 drills):
            # readers already can't use it, and the candidate has passed every
            # check, so publishing it is strictly better than failing. Compare
            # with the previous build instead, if that one is readable.
            record.notices.append(f"published warehouse was unreadable ({type(error).__name__}); replaced")
            if not _readable(self.paths.previous):
                return {"published_unreadable": True, "columns": len(new)}
            old = _columns(self.paths.previous)
        changes = diff_columns(old, new)
        if any(changes.values()):
            _append_jsonl(self.paths.runs / "schema_changes.jsonl",
                          {"run_id": record.run_id, "layer": "warehouse", **changes})
        breaking = [c for c in changes["removed"] + changes["type_changed"] if c.startswith(PUBLIC_SCHEMA + ".")]
        if breaking and not self.allow_schema_change:
            raise StageFailed(
                "breaking change to public mart columns: " + ", ".join(breaking)
                + " (re-run with --allow-schema-change once consumers are ready)"
            )
        if breaking:
            record.notices.append("published a breaking mart change (allowed): " + ", ".join(breaking))
        return {k: len(v) for k, v in changes.items()}

    def _stage_publish(self, record: RunRecord) -> dict[str, Any]:
        candidate = self.paths.candidate(record.run_id)
        # Keep the outgoing build for rollback, unless it is broken: never
        # overwrite a good previous build with an unreadable one.
        if _readable(self.paths.warehouse):
            shutil.copy2(self.paths.warehouse, self.paths.previous)
        self.paths.warehouse.parent.mkdir(parents=True, exist_ok=True)
        # One atomic rename: a reader opening the warehouse gets either the
        # old complete file or the new complete file, never a mixture.
        os.replace(candidate, self.paths.warehouse)
        return {"bytes": self.paths.warehouse.stat().st_size}

    def _stage_report(self, record: RunRecord) -> dict[str, Any]:
        rec = write_report(self.paths.report, self.paths.raw, self.paths.staging,
                           self.paths.current, self.paths.warehouse)
        if not rec.ok:
            raise StageFailed("report reconciliation failed after publish")
        return {"path": str(self.paths.report)}


def _child_peak_rss_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def _columns(database: Path) -> dict[str, str]:
    """'schema.table.column' -> data type, for the checked schemas."""
    con = duckdb.connect(str(database), read_only=True)
    try:
        rows = con.execute(
            "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns "
            f"WHERE table_schema IN {CHECKED_SCHEMAS}"
        ).fetchall()
    finally:
        con.close()
    return {f"{s}.{t}.{c}": dtype for s, t, c, dtype in rows}


def _monthly_totals(database: Path) -> dict[str, tuple[Any, Any]] | None:
    """year_month -> (net_sales_exact, all_lines_exact); None if the mart isn't there."""
    con = duckdb.connect(str(database), read_only=True)
    try:
        return {m: (n, a) for m, n, a in con.execute(
            "SELECT year_month, net_sales_exact, all_lines_exact FROM main_marts.mart_sales_monthly"
        ).fetchall()}
    except duckdb.Error:
        return None
    finally:
        con.close()


def _readable(database: Path) -> bool:
    if not database.exists():
        return False
    try:
        _columns(database)
    except duckdb.Error:
        return False
    return True


def rollback(paths: Paths) -> dict[str, Any]:
    """Put the previous published build back (``python -m retail_warehouse rollback``).

    The previous build is copied into place with one atomic rename, so it
    stays available; the build being replaced is kept as
    ``retail.rolled_back.duckdb`` for investigation. Takes the run lock, so it
    can't race a run. The next ``run`` publishes a fresh build again: roll
    back to buy time, then fix the cause.
    """
    rollback_id = f"rollback_{datetime.now(UTC):%Y%m%dT%H%M%SZ}_{secrets.token_hex(2)}"
    with RunLock(paths.runs / ".lock", rollback_id):
        if not _readable(paths.previous):
            raise StageFailed(f"no readable previous build at {paths.previous}; re-run instead")
        rolled_back = paths.warehouse.with_name(paths.warehouse.stem + ".rolled_back.duckdb")
        if paths.warehouse.exists():
            shutil.copy2(paths.warehouse, rolled_back)
        tmp = paths.warehouse.with_name(paths.warehouse.name + ".rollback.tmp")
        shutil.copy2(paths.previous, tmp)
        os.replace(tmp, paths.warehouse)
        entry = {"run_id": rollback_id, "status": "rolled_back", "started_at": _now(), "seconds": 0,
                 "failed_stage": None, "notices": 1}
        _append_jsonl(paths.runs / "runs.jsonl", entry)
    return {**entry, "kept_as": str(rolled_back)}


def retract_ingestion(paths: Paths, ingestion_id: str, reason: str) -> dict[str, Any]:
    """Take one ingestion out of the pipeline (``python -m retail_warehouse retract``).

    The raw bytes stay (raw is never edited): a retraction line is appended to
    the manifest, and every layer that reads only accepted files skips it.
    Its staging parts are derived data, so they are removed now; the next
    ``run`` rebuilds the current layer and the warehouse without it, and the
    restatement check names the past months that change. Takes the run lock.
    """
    paths = Paths(**{k: Path(v).resolve() for k, v in vars(paths).items()})
    with RunLock(paths.runs / ".lock", f"retract_{ingestion_id}"):
        retraction = retract(paths.raw, ingestion_id, reason)
        removed: list[str] = []
        still_used = any(
            r["sha256"] == retraction["sha256"] and r["status"] == "accepted"
            for r in Manifest(paths.raw / "manifest.jsonl").records()
        )
        if retraction["contract"] == "online_retail_raw" and not still_used:
            part = f"part-{retraction['sha256'][:16]}.parquet"
            for stale in sorted(paths.staging.glob(f"sales_lines/invoice_month=*/{part}")) + sorted(
                paths.staging.glob(f"rejected_lines/{part}")
            ):
                stale.unlink()
                removed.append(str(stale.relative_to(paths.staging)))
                if stale.parent.name.startswith("invoice_month=") and not any(stale.parent.iterdir()):
                    stale.parent.rmdir()
        _append_jsonl(paths.runs / "runs.jsonl", {
            "run_id": retraction["retraction_id"], "status": "retracted", "started_at": _now(), "seconds": 0,
            "failed_stage": None, "notices": 1, "retracts": ingestion_id, "reason": retraction["reason"],
        })
    return {**retraction, "staging_removed": removed}


def diff_columns(old: dict[str, str], new: dict[str, str]) -> dict[str, list[str]]:
    return {
        "added": sorted(set(new) - set(old)),
        "removed": sorted(set(old) - set(new)),
        "type_changed": sorted(f"{c} ({old[c]} -> {new[c]})" for c in set(old) & set(new) if old[c] != new[c]),
    }


def format_run(record: dict[str, Any]) -> str:
    lines = [f"run {record['run_id']}: {record['status']} in {record.get('seconds') or 0:.1f}s", ""]
    lines.append(f"{'stage':18} {'status':10} {'tries':>5} {'seconds':>8}  details")
    for s in record["stages"]:
        details = ", ".join(f"{k}={v}" for k, v in s["metrics"].items() if k != "peak_rss_mb")
        if s["error"]:
            details = s["error"] + (f" | {details}" if details else "")
        seconds = "" if s["seconds"] is None else f"{s['seconds']:.2f}"
        lines.append(f"{s['name']:18} {s['status']:10} {s['attempts'] or '':>5} {seconds:>8}  {details}")
    for notice in record["notices"]:
        lines.append(f"NOTE  {notice}")
    return "\n".join(lines)
