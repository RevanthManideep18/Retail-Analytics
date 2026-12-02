"""Staging: turn accepted raw files into typed, validated sales lines.

Every raw record becomes exactly one of:

- an accepted ``StagedLine`` (typed values + quality flags), or
- a ``RejectedLine`` (original text + every reject reason).

Rules live in contracts/sales_line_staging.v1.json (thresholds, time zone,
reason and flag codes); this module implements them.

Two identities per row:

- ``source_row_id``: file hash + CSV record number. Unique per physical row,
  so two identical lines stay two rows, and re-staging the same file gives
  the same IDs.
- ``line_key``: invoice | stock code | occurrence number. Survives a corrected
  re-send of the file (new hash), so Milestone 4 can replace old versions.
"""

from __future__ import annotations

import csv
import json
import re
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from retail_warehouse.ingest import Manifest

INVOICE_RE = re.compile(r"^([CA]?)(\d{6})$")
PRODUCT_CODE_RE = re.compile(r"^\d{5}[A-Z]{0,2}$")
INTEGER_RE = re.compile(r"^-?\d+$")
DECIMAL_RE = re.compile(r"^-?\d+(\.\d+)?$")
CUSTOMER_RE = re.compile(r"^\d{5}$")
CUSTOMER_FLOAT_RE = re.compile(r"^(\d{5})\.0+$")
# Service codes seen in UCI-style retail data: postage, manual, bad debt, ...
NON_PRODUCT_CODES = frozenset({
    "POST", "DOT", "M", "D", "C2", "B", "S", "CRUK", "PADS", "AMAZONFEE", "BANK CHARGES",
})
INVOICE_TYPES = {"": "sale", "C": "cancellation", "A": "adjustment"}


class StagingError(RuntimeError):
    """The file can't be staged at all (wrong status, missing file...)."""


@dataclass(frozen=True)
class StagingContract:
    version: int
    timezone: ZoneInfo
    timestamp_format: str
    currency: str
    max_unit_price_decimals: int
    price_outlier_threshold: Decimal
    quantity_outlier_threshold: int
    reject_reasons: frozenset[str]
    flags: frozenset[str]

    @classmethod
    def load(cls, path: Path) -> StagingContract:
        spec = json.loads(path.read_text(encoding="utf-8"))
        s = spec["settings"]
        return cls(
            version=spec["version"],
            timezone=ZoneInfo(s["source_timezone"]),
            timestamp_format=s["timestamp_format"],
            currency=s["currency"],
            max_unit_price_decimals=s["max_unit_price_decimals"],
            price_outlier_threshold=Decimal(s["price_outlier_threshold"]),
            quantity_outlier_threshold=s["quantity_outlier_threshold"],
            reject_reasons=frozenset(spec["reject_reasons"]),
            flags=frozenset(spec["flags"]),
        )


@dataclass(frozen=True)
class StagedLine:
    source_row_id: str
    source_file_sha256: str
    source_record_number: int
    ingestion_id: str
    line_key: str
    invoice_no: str
    invoice_type: str
    stock_code: str
    product_category: str
    description: str | None
    quantity: int
    unit_price: Decimal
    line_amount: Decimal
    currency: str
    invoice_ts_local: datetime
    invoice_ts_utc: datetime
    invoice_date_local: date
    customer_id: str | None
    country: str
    flags: tuple[str, ...]


@dataclass(frozen=True)
class RejectedLine:
    source_row_id: str
    source_file_sha256: str
    source_record_number: int
    ingestion_id: str
    line_key: str
    raw: dict[str, str]
    reasons: tuple[str, ...]


@dataclass
class StagingResult:
    ingestion_id: str
    source_file_sha256: str
    accepted: list[StagedLine] = field(default_factory=list)
    rejected: list[RejectedLine] = field(default_factory=list)

    @property
    def input_count(self) -> int:
        return len(self.accepted) + len(self.rejected)

    def reason_counts(self) -> Counter[str]:
        return Counter(r for line in self.rejected for r in line.reasons)

    def flag_counts(self) -> Counter[str]:
        return Counter(f for line in self.accepted for f in line.flags)


def resolve_local_time(
    local: datetime, tz: ZoneInfo
) -> tuple[datetime, list[str]]:
    """Interpret a naive wall-clock time in ``tz`` and return (UTC instant, flags).

    Around daylight-saving changes a wall-clock time can be missing (spring:
    clocks jump 01:00 -> 02:00) or repeated (autumn: 02:00 -> 01:00). We
    always use the earlier offset (fold=0) and flag the row, so the choice is
    visible rather than silent.
    """
    earlier = local.replace(tzinfo=tz, fold=0)
    later = local.replace(tzinfo=tz, fold=1)
    flags = []
    if earlier.utcoffset() != later.utcoffset():
        round_trip = earlier.astimezone(UTC).astimezone(tz).replace(tzinfo=None)
        flags.append("nonexistent_local_time" if round_trip != local else "ambiguous_local_time")
    return earlier.astimezone(UTC), flags


def _clean_text(value: str, flags: set[str]) -> str:
    cleaned = value.strip()
    if cleaned != value:
        flags.add("text_trimmed")
    return cleaned


def validate_record(
    values: list[str], contract: StagingContract, received_at_utc: datetime | None = None
) -> tuple[dict[str, Any] | None, list[str], list[str]]:
    """Return (typed fields, reject reasons, flags). Fields is None if rejected.

    ``received_at_utc`` is when the raw file was ingested. A sale can't have
    happened after the file reporting it arrived, so a later timestamp is a
    typo (ADR 0014). Without the check, one wrong year pushes the current
    layer's watermark into the future and every later delivery looks late.
    """
    if len(values) != 8:
        return None, ["wrong_field_count"], []
    raw_invoice, raw_code, raw_desc, raw_qty, raw_date, raw_price, raw_customer, raw_country = values
    reasons: list[str] = []
    flag_set: set[str] = set()

    invoice_no = _clean_text(raw_invoice, flag_set)
    match = INVOICE_RE.match(invoice_no)
    invoice_type = INVOICE_TYPES[match.group(1)] if match else None
    if not match:
        reasons.append("invalid_invoice_no")

    stock_code = _clean_text(raw_code, flag_set)
    if stock_code != stock_code.upper():
        flag_set.add("stock_code_normalized")
        stock_code = stock_code.upper()
    if not stock_code:
        reasons.append("missing_stock_code")
    if PRODUCT_CODE_RE.match(stock_code):
        product_category = "product"
    elif stock_code in NON_PRODUCT_CODES:
        product_category = "non_product"
        flag_set.add("non_product_line")
    else:
        product_category = "unrecognized"
        if stock_code:
            flag_set.add("unrecognized_stock_code")

    description = _clean_text(raw_desc, flag_set) or None
    if description is None:
        flag_set.add("missing_description")

    quantity = None
    qty_text = raw_qty.strip()
    if not INTEGER_RE.match(qty_text):
        reasons.append("invalid_quantity")
    else:
        quantity = int(qty_text)
        if quantity == 0:
            reasons.append("zero_quantity")
        if abs(quantity) >= contract.quantity_outlier_threshold:
            flag_set.add("quantity_outlier")
        if invoice_type == "cancellation" and quantity > 0:
            reasons.append("cancellation_with_positive_quantity")
        if invoice_type != "cancellation" and quantity < 0:
            flag_set.add("negative_quantity_without_cancellation")

    local_ts = utc_ts = None
    try:
        local_ts = datetime.strptime(raw_date.strip(), contract.timestamp_format)
    except ValueError:
        reasons.append("invalid_invoice_date")
    else:
        utc_ts, time_flags = resolve_local_time(local_ts, contract.timezone)
        flag_set.update(time_flags)
        if received_at_utc is not None and utc_ts > received_at_utc:
            reasons.append("invoice_after_file_received")

    unit_price = None
    price_text = raw_price.strip()
    if not DECIMAL_RE.match(price_text):
        reasons.append("invalid_unit_price")
    else:
        try:
            unit_price = Decimal(price_text)
        except InvalidOperation:  # pragma: no cover - regex already guarantees a decimal
            reasons.append("invalid_unit_price")
        else:
            decimals = -unit_price.as_tuple().exponent
            if decimals > contract.max_unit_price_decimals:
                reasons.append("unit_price_too_precise")
            if unit_price < 0 and invoice_type != "adjustment":
                reasons.append("negative_price_not_adjustment")
            if unit_price == 0:
                flag_set.add("zero_price")
            if abs(unit_price) >= contract.price_outlier_threshold:
                flag_set.add("price_outlier")

    customer_text = raw_customer.strip()
    if customer_text != raw_customer:
        flag_set.add("text_trimmed")
    customer_id = None
    if not customer_text:
        flag_set.add("missing_customer")
    elif CUSTOMER_RE.match(customer_text):
        customer_id = customer_text
    elif m := CUSTOMER_FLOAT_RE.match(customer_text):
        customer_id = m.group(1)
        flag_set.add("customer_id_float_suffix")
    else:
        reasons.append("invalid_customer_id")

    country = _clean_text(raw_country, flag_set)
    if not country:
        reasons.append("missing_country")

    flags = sorted(flag_set)
    if reasons:
        return None, reasons, flags
    return (
        {
            "invoice_no": invoice_no,
            "invoice_type": invoice_type,
            "stock_code": stock_code,
            "product_category": product_category,
            "description": description,
            "quantity": quantity,
            "unit_price": unit_price,
            # Decimal × int is exact: no float, no rounding. Rounding to pence
            # happens only in reports, under documented rules.
            "line_amount": unit_price * quantity,
            "currency": contract.currency,
            "invoice_ts_local": local_ts,
            "invoice_ts_utc": utc_ts,
            "invoice_date_local": local_ts.date(),
            "customer_id": customer_id,
            "country": country,
        },
        [],
        flags,
    )


def _records(path: Path) -> Iterator[tuple[int, list[str], list[str]]]:
    """Yield (record_number, header, values), streaming. Record 1 = first data row."""
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        for number, values in enumerate(reader, start=1):
            yield number, header, values


DEFAULT_CHUNK_ROWS = 50_000  # records validated and held in Python at once (ADR 0017)


def stage_file_chunks(
    raw_path: Path,
    ingestion_id: str,
    file_sha256: str,
    contract: StagingContract,
    received_at_utc: datetime | None = None,
    chunk_rows: int = DEFAULT_CHUNK_ROWS,
) -> Iterator[StagingResult]:
    """Validate a raw file in chunks of ``chunk_rows`` records (streaming).

    Memory stays bounded by the chunk size instead of growing with the file:
    the whole UCI file (541,909 rows) held as Python objects needed 1.25 GB.
    The only state carried across chunks is the occurrence counter behind
    ``line_key`` (a key's number counts earlier records with the same invoice
    and stock code anywhere in the file), so chunking can't change any value.
    Always yields at least one chunk, so an empty file is still recorded.
    """
    if chunk_rows < 1:
        raise ValueError("chunk_rows must be at least 1")
    occurrences: Counter[tuple[str, str]] = Counter()
    chunk = StagingResult(ingestion_id=ingestion_id, source_file_sha256=file_sha256)
    yielded = False
    for number, header, values in _records(raw_path):
        source_row_id = f"{file_sha256[:16]}-{number:07d}"
        invoice_part = values[0].strip() if values else ""
        code_part = values[1].strip().upper() if len(values) > 1 else ""
        occurrences[(invoice_part, code_part)] += 1
        line_key = f"{invoice_part}|{code_part}|{occurrences[(invoice_part, code_part)]}"

        fields, reasons, flags = validate_record(values, contract, received_at_utc)
        if fields is None:
            chunk.rejected.append(
                RejectedLine(
                    source_row_id=source_row_id,
                    source_file_sha256=file_sha256,
                    source_record_number=number,
                    ingestion_id=ingestion_id,
                    line_key=line_key,
                    raw=dict(zip(header, values)) | (
                        {"_extra_fields": values[len(header):]} if len(values) > len(header) else {}
                    ),
                    reasons=tuple(reasons),
                )
            )
        else:
            chunk.accepted.append(
                StagedLine(
                    source_row_id=source_row_id,
                    source_file_sha256=file_sha256,
                    source_record_number=number,
                    ingestion_id=ingestion_id,
                    line_key=line_key,
                    flags=tuple(flags),
                    **fields,
                )
            )
        if chunk.input_count >= chunk_rows:
            yield chunk
            yielded = True
            chunk = StagingResult(ingestion_id=ingestion_id, source_file_sha256=file_sha256)
    if chunk.input_count or not yielded:
        yield chunk


def stage_file(
    raw_path: Path,
    ingestion_id: str,
    file_sha256: str,
    contract: StagingContract,
    received_at_utc: datetime | None = None,
) -> StagingResult:
    """The whole file as one result (small files, tests, previews)."""
    result = StagingResult(ingestion_id=ingestion_id, source_file_sha256=file_sha256)
    for chunk in stage_file_chunks(raw_path, ingestion_id, file_sha256, contract, received_at_utc):
        result.accepted.extend(chunk.accepted)
        result.rejected.extend(chunk.rejected)
    return result


def _accepted_record(raw_root: Path, ingestion_id: str) -> dict[str, Any]:
    records = {r["ingestion_id"]: r for r in Manifest(raw_root / "manifest.jsonl").records()}
    record = records.get(ingestion_id)
    if record is None:
        raise StagingError(f"no manifest record {ingestion_id!r}")
    if record["contract"] != SALES_RAW_CONTRACT:
        raise StagingError(f"{ingestion_id} is a {record['contract']!r} file, not sales; dbt reads it")
    if record["status"] != "accepted":
        hint = f" (already stored by {record['duplicate_of']})" if record.get("duplicate_of") else ""
        raise StagingError(
            f"{ingestion_id} has status {record['status']!r}{hint}; only 'accepted' files are staged"
        )
    return record


def stage_ingestion_chunks(
    raw_root: Path, ingestion_id: str, contract: StagingContract, chunk_rows: int = DEFAULT_CHUNK_ROWS
) -> Iterator[StagingResult]:
    """Stage the raw file stored by one *accepted* manifest record, in chunks."""
    record = _accepted_record(raw_root, ingestion_id)  # checked before the first chunk
    return stage_file_chunks(
        raw_root / record["stored_path"], ingestion_id, record["sha256"], contract,
        received_at_utc=datetime.fromisoformat(record["ingested_at_utc"]), chunk_rows=chunk_rows,
    )


def stage_ingestion(raw_root: Path, ingestion_id: str, contract: StagingContract) -> StagingResult:
    """Stage the raw file stored by one *accepted* manifest record (all at once)."""
    record = _accepted_record(raw_root, ingestion_id)
    return stage_file(
        raw_root / record["stored_path"], ingestion_id, record["sha256"], contract,
        received_at_utc=datetime.fromisoformat(record["ingested_at_utc"]),
    )


SALES_RAW_CONTRACT = "online_retail_raw"


def accepted_ingestions(raw_root: Path) -> list[str]:
    """Accepted sales files. Other sources (the customer change feed) are
    read by dbt, not by Python staging."""
    return [
        r["ingestion_id"]
        for r in Manifest(raw_root / "manifest.jsonl").records()
        if r["status"] == "accepted" and r["contract"] == SALES_RAW_CONTRACT
    ]


def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)  # never float: "3.765" stays "3.765"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, tuple):
        return list(value)
    return value


def write_preview(result: StagingResult, out_dir: Path) -> dict[str, Any]:
    """Write accepted/rejected JSON Lines + a summary. Milestone 3 replaces this with Parquet."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, rows in (("accepted", result.accepted), ("rejected", result.rejected)):
        with (out_dir / f"{name}.jsonl").open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps({k: _jsonable(v) for k, v in row.__dict__.items()}) + "\n")
    summary = {
        "ingestion_id": result.ingestion_id,
        "source_file_sha256": result.source_file_sha256,
        "input_records": result.input_count,
        "accepted": len(result.accepted),
        "rejected": len(result.rejected),
        "reject_reasons": dict(sorted(result.reason_counts().items())),
        "flags": dict(sorted(result.flag_counts().items())),
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary
