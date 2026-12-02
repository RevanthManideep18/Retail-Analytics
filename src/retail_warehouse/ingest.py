"""Raw landing: preserve source files exactly as received, with a manifest.

Rules of the raw layer:

1. Bytes are never changed. A stored file's SHA-256 must equal the
   original's, and stored files are made read-only.
2. Storage is content-addressed: data/raw/<source>/sha256-<hash>/<name>.
   The same bytes always land in the same place.
3. Every ingestion *attempt* appends one line to data/raw/manifest.jsonl.
   The manifest is append-only: earlier lines are never rewritten.
4. Identical bytes for the same source are a *repeated ingestion*. The
   attempt is recorded (status "duplicate_ingestion"), but nothing is
   copied, so downstream stages can't double-count a re-sent file.
5. A file whose header doesn't match any known contract version is still
   preserved (it's evidence), but marked "rejected_schema" so later stages
   skip it. Raw keeps everything; staging decides what is usable.
6. A file ingested by mistake is *retracted* (ADR 0018), never deleted: a
   retraction is one more manifest line naming the ingestion. Readers then
   see that ingestion with status "retracted"; its bytes stay, verifiable.

Values are not parsed here. Types and business rules belong to staging.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

MANIFEST_FORMAT_VERSION = 1
CHUNK_BYTES = 1024 * 1024  # hash in 1 MiB chunks: memory use stays flat for any file size


class IngestionError(RuntimeError):
    """The file could not be ingested at all (nothing was recorded)."""


@dataclass(frozen=True)
class Contract:
    name: str
    version: int
    encoding: str
    columns: tuple[str, ...]


def load_contracts(contracts_dir: Path) -> list[Contract]:
    """Load raw-layer contracts only (each contract file declares its layer)."""
    contracts = []
    for path in sorted(contracts_dir.glob("*.v*.json")):
        spec = json.loads(path.read_text(encoding="utf-8"))
        if spec.get("layer") != "raw":
            continue
        contracts.append(
            Contract(
                name=spec["contract"],
                version=spec["version"],
                encoding=spec["encoding"],
                columns=tuple(c["name"] for c in spec["columns"]),
            )
        )
    return contracts


def load_sources(contracts_dir: Path) -> dict[str, dict[str, Any]]:
    return json.loads((contracts_dir / "sources.json").read_text(encoding="utf-8"))


def sha256_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK_BYTES):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def inspect_csv(path: Path, encoding: str) -> tuple[list[str], int]:
    """Return (header, number of data rows). Streams; never loads the whole file.

    Uses the csv module rather than counting lines, because a quoted value
    may legally contain a newline.
    """
    # utf-8-sig also accepts a leading byte-order mark, which spreadsheet
    # exports often add; without it the first column name would be "﻿InvoiceNo".
    codec = "utf-8-sig" if encoding.lower() in ("utf-8", "utf8") else encoding
    with path.open(encoding=codec, newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, [])
        row_count = sum(1 for _ in reader)
    return header, row_count


def match_schema(
    header: list[str], contracts: list[Contract], contract_name: str
) -> tuple[Contract | None, dict[str, list[str]]]:
    """Find the contract version whose columns equal the header exactly.

    Returns (contract, {}) on a match, else (None, diff against the newest
    version) so the manifest explains *what* changed.
    """
    candidates = sorted(
        (c for c in contracts if c.name == contract_name), key=lambda c: c.version
    )
    for contract in candidates:
        if tuple(header) == contract.columns:
            return contract, {}
    if not candidates:
        return None, {"error": [f"no contract named {contract_name!r}"]}
    newest = candidates[-1]
    expected, actual = list(newest.columns), header
    return None, {
        "compared_with_version": [str(newest.version)],
        "missing_columns": [c for c in expected if c not in actual],
        "unexpected_columns": [c for c in actual if c not in expected],
        "order_changed": (
            ["true"] if set(expected) == set(actual) and expected != actual else []
        ),
    }


class Manifest:
    """Append-only JSON Lines file: one ingestion attempt per line, plus
    retraction lines (``record_type: retraction``) that never rewrite one."""

    def __init__(self, path: Path):
        self.path = path

    def _lines(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self.path.open(encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]

    def retractions(self) -> list[dict[str, Any]]:
        return [r for r in self._lines() if r.get("record_type") == "retraction"]

    def records(self) -> list[dict[str, Any]]:
        """Ingestion attempts, in order. A retracted one is reported with
        status "retracted" (its original status and the retraction kept
        alongside), so every reader that uses only "accepted" files skips it."""
        lines = self._lines()
        retracted = {r["retracts"]: r for r in lines if r.get("record_type") == "retraction"}
        out = []
        for r in lines:
            if r.get("record_type") == "retraction":
                continue
            if r.get("ingestion_id") in retracted:
                ret = retracted[r["ingestion_id"]]
                r = {**r, "status": "retracted", "status_before_retraction": r["status"],
                     "retraction_id": ret["retraction_id"], "retraction_reason": ret["reason"],
                     "retracted_at_utc": ret["retracted_at_utc"]}
            out.append(r)
        return out

    def append(self, record: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n"
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())  # the record is on disk before we report success

    def first_stored(self, source_name: str, sha256: str) -> dict[str, Any] | None:
        for record in self.records():
            if (
                record["source_name"] == source_name
                and record["sha256"] == sha256
                and record["status"] != "duplicate_ingestion"
            ):
                return record
        return None


def retract(raw_root: Path, ingestion_id: str, reason: str) -> dict[str, Any]:
    """Append a retraction for an accepted ingestion. Nothing is deleted.

    Only accepted files are used downstream, so only they can be retracted.
    Identical bytes delivered again later are a duplicate of the retracted
    ingestion, so they stay out too: the decision sticks.
    """
    if not reason.strip():
        raise IngestionError("a retraction needs a reason")
    manifest = Manifest(raw_root / "manifest.jsonl")
    target = next((r for r in manifest.records() if r["ingestion_id"] == ingestion_id), None)
    if target is None:
        raise IngestionError(f"no ingestion {ingestion_id!r} in the manifest")
    if target["status"] == "retracted":
        raise IngestionError(f"{ingestion_id} was already retracted ({target['retraction_id']})")
    if target["status"] != "accepted":
        raise IngestionError(f"{ingestion_id} has status {target['status']!r}; only accepted ingestions are used, "
                             "so only they can be retracted")
    retracted_at = datetime.now(UTC)
    record = {
        "record_type": "retraction",
        "retraction_id": f"ret_{retracted_at:%Y%m%dT%H%M%S%fZ}_{target['sha256'][:8]}",
        "retracts": ingestion_id,
        "status": "retraction",
        "source_name": target["source_name"],
        "contract": target["contract"],
        "sha256": target["sha256"],
        "original_filename": target["original_filename"],
        "reason": reason.strip(),
        "retracted_at_utc": retracted_at.isoformat(),
    }
    manifest.append(record)
    return record


def _copy_immutably(source: Path, destination: Path, expected_sha256: str) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = destination.with_name(destination.name + ".partial")
    with source.open("rb") as src, tmp.open("wb") as dst:
        while chunk := src.read(CHUNK_BYTES):
            dst.write(chunk)
        dst.flush()
        os.fsync(dst.fileno())
    copied_sha256, _ = sha256_file(tmp)
    if copied_sha256 != expected_sha256:
        tmp.unlink()
        raise IngestionError(f"copy of {source} does not match its hash; nothing stored")
    os.replace(tmp, destination)  # atomic: readers see no file or the whole file
    destination.chmod(0o444)  # read-only: a reminder that raw is never edited


def ingest_file(
    source_path: Path,
    source_name: str,
    raw_root: Path,
    contracts_dir: Path,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, Any]:
    """Land one file in the raw layer and return its manifest record."""
    if not source_path.is_file():
        raise IngestionError(f"source file not found: {source_path}")
    sources = load_sources(contracts_dir)
    if source_name not in sources:
        raise IngestionError(
            f"unknown source {source_name!r}; known sources: {', '.join(sorted(sources))}"
        )
    source = sources[source_name]
    manifest = Manifest(raw_root / "manifest.jsonl")

    sha256, byte_size = sha256_file(source_path)
    ingested_at = now()
    record: dict[str, Any] = {
        "manifest_format_version": MANIFEST_FORMAT_VERSION,
        "ingestion_id": f"ing_{ingested_at:%Y%m%dT%H%M%S%fZ}_{sha256[:8]}",
        "ingested_at_utc": ingested_at.isoformat(),
        "source_name": source_name,
        "source_synthetic": source["synthetic"],
        "source_origin": source["origin"],
        "source_license": source["license"],
        "source_attribution": source["attribution"],
        "original_path": str(source_path.resolve()),
        "original_filename": source_path.name,
        "original_modified_at_utc": datetime.fromtimestamp(
            source_path.stat().st_mtime, UTC
        ).isoformat(),
        "sha256": sha256,
        "byte_size": byte_size,
    }

    previous = manifest.first_stored(source_name, sha256)
    if previous is not None:
        record.update(
            status="duplicate_ingestion",
            duplicate_of=previous["ingestion_id"],
            stored_path=previous["stored_path"],
            row_count=previous["row_count"],
            header=previous["header"],
            contract=previous["contract"],
            schema_version=previous["schema_version"],
            schema_diff=previous["schema_diff"],
        )
        manifest.append(record)
        return record

    contracts = load_contracts(contracts_dir)
    contract_name = source["expected_schema"]
    encoding = next((c.encoding for c in contracts if c.name == contract_name), "utf-8")
    try:
        header, row_count = inspect_csv(source_path, encoding)
        contract, schema_diff = match_schema(header, contracts, contract_name)
        status = "accepted" if contract else "rejected_schema"
    except (UnicodeDecodeError, csv.Error) as error:
        header, row_count, contract = [], None, None
        schema_diff = {"error": [f"{type(error).__name__}: {error}"]}
        status = "rejected_unreadable"

    # "sha256-<hash>", not "sha256=<hash>": tools like DuckDB treat key=value
    # folder names as Hive partitions and silently add a "sha256" column.
    stored_dir = raw_root / source_name / f"sha256-{sha256}"
    stored_file = stored_dir / source_path.name
    _copy_immutably(source_path, stored_file, sha256)

    record.update(
        status=status,
        duplicate_of=None,
        stored_path=str(stored_file.relative_to(raw_root)),
        row_count=row_count,
        header=header,
        contract=contract_name,
        schema_version=contract.version if contract else None,
        schema_diff=schema_diff,
    )
    (stored_dir / "metadata.json").write_text(
        json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    manifest.append(record)  # last: the manifest only mentions files that fully exist
    return record


def verify_raw(raw_root: Path) -> list[tuple[str, str]]:
    """Re-hash every stored file. Returns (stored_path, problem) pairs; empty = all good."""
    problems = []
    seen = set()
    for record in Manifest(raw_root / "manifest.jsonl").records():
        if record["status"] == "duplicate_ingestion" or record["stored_path"] in seen:
            continue
        seen.add(record["stored_path"])
        path = raw_root / record["stored_path"]
        if not path.exists():
            problems.append((record["stored_path"], "missing"))
            continue
        actual, _ = sha256_file(path)
        if actual != record["sha256"]:
            problems.append((record["stored_path"], f"hash mismatch: {actual}"))
    return problems
