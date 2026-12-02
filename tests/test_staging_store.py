"""Partitioned Parquet staging: types, partitions, idempotency, isolation, rejects."""

import dataclasses
import hashlib
import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from retail_warehouse import fixtures
from retail_warehouse.ingest import ingest_file
from retail_warehouse.stage import StagingContract, stage_ingestion
from retail_warehouse.staging_store import rejected_lines_sql, sales_lines_sql, write_staging

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
CONTRACT_PATH = CONTRACTS / "sales_line_staging.v1.json"
CONTRACT = StagingContract.load(CONTRACT_PATH)


@pytest.fixture
def env(tmp_path):
    raw, staging = tmp_path / "raw", tmp_path / "staging"
    good = ingest_file(fixtures.write_fixture(tmp_path / "in" / "good.csv"), "online_retail_synthetic", raw, CONTRACTS)
    bad = ingest_file(fixtures.write_malformed_fixture(tmp_path / "in" / "bad.csv"), "online_retail_synthetic", raw, CONTRACTS)
    good_result = stage_ingestion(raw, good["ingestion_id"], CONTRACT)
    bad_result = stage_ingestion(raw, bad["ingestion_id"], CONTRACT)
    return staging, good_result, bad_result


def query(sql):
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        return con.execute(sql).fetchall()
    finally:
        con.close()


def file_hashes(staging):
    return {
        str(p.relative_to(staging)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(staging.rglob("*.parquet"))
    }


def test_partitions_follow_the_uk_business_month(env):
    staging, good, _ = env
    written = write_staging(good, staging, CONTRACT_PATH)

    expected = Counter(line.invoice_date_local.strftime("%Y-%m") for line in good.accepted)
    assert written.partitions == dict(sorted(expected.items()))
    assert set(written.partitions) == {"2010-12", "2011-01", "2011-03", "2011-10"}
    assert sum(written.partitions.values()) == 176
    months = dict(query(
        f"SELECT invoice_no, invoice_month FROM {sales_lines_sql(staging)} WHERE invoice_no IN ('900017','900018')"
    ))
    assert months == {"900017": "2010-12", "900018": "2011-01"}


def test_parquet_keeps_contract_types_exactly(env):
    staging, good, _ = env
    write_staging(good, staging, CONTRACT_PATH)
    types = dict(query(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {sales_lines_sql(staging)})"))
    assert types["unit_price"] == "DECIMAL(18,3)"
    assert types["line_amount"] == "DECIMAL(18,3)"
    assert types["invoice_ts_utc"] == "TIMESTAMP WITH TIME ZONE"
    assert types["invoice_ts_local"] == "TIMESTAMP"
    assert types["invoice_date_local"] == "DATE"
    assert types["flags"] == "VARCHAR[]"
    assert types["invoice_month"] == "VARCHAR"
    [(amount,)] = query(f"SELECT line_amount FROM {sales_lines_sql(staging)} WHERE invoice_no = '900011'")
    assert amount == Decimal("3.765")


def test_two_source_files_share_a_month_partition(env):
    staging, good, bad = env
    write_staging(good, staging, CONTRACT_PATH)
    write_staging(bad, staging, CONTRACT_PATH)
    december = sorted(p.name for p in (staging / "sales_lines" / "invoice_month=2010-12").iterdir())
    assert december == sorted([f"part-{good.source_file_sha256[:16]}.parquet",
                               f"part-{bad.source_file_sha256[:16]}.parquet"])
    assert query(f"SELECT count(*) FROM {sales_lines_sql(staging)}") == [(177,)]


def test_restaging_is_idempotent_byte_for_byte(env):
    staging, good, bad = env
    write_staging(good, staging, CONTRACT_PATH)
    write_staging(bad, staging, CONTRACT_PATH)
    before = file_hashes(staging)
    write_staging(good, staging, CONTRACT_PATH)
    write_staging(bad, staging, CONTRACT_PATH)
    assert file_hashes(staging) == before
    assert query(f"SELECT count(*) FROM {sales_lines_sql(staging)}") == [(177,)]  # not doubled


def test_restaging_one_source_leaves_others_untouched(env):
    staging, good, bad = env
    write_staging(good, staging, CONTRACT_PATH)
    write_staging(bad, staging, CONTRACT_PATH)
    bad_part = staging / "sales_lines" / "invoice_month=2010-12" / f"part-{bad.source_file_sha256[:16]}.parquet"
    stat_before = bad_part.stat().st_mtime_ns
    write_staging(good, staging, CONTRACT_PATH)
    assert bad_part.stat().st_mtime_ns == stat_before


def test_parts_a_source_no_longer_produces_are_removed(env):
    staging, good, _ = env
    write_staging(good, staging, CONTRACT_PATH)
    december_only = dataclasses.replace(
        good, accepted=[l for l in good.accepted if l.invoice_date_local.month == 12]
    )
    written = write_staging(december_only, staging, CONTRACT_PATH)
    assert set(written.partitions) == {"2010-12"}
    assert len(written.files_removed) == 3
    assert sorted(p.name for p in (staging / "sales_lines").iterdir()) == ["invoice_month=2010-12"]


def test_rejected_lines_are_queryable_with_original_text(env):
    staging, _, bad = env
    write_staging(bad, staging, CONTRACT_PATH)
    rows = query(
        f"SELECT source_record_number, json_extract_string(raw, '$.UnitPrice'), reasons "
        f"FROM {rejected_lines_sql(staging)} ORDER BY 1"
    )
    assert len(rows) == 14
    assert (4, "£1.25", ["invalid_unit_price"]) in rows


def test_rejected_file_is_emptied_not_removed_when_a_restage_has_no_rejects(env):
    staging, _, bad = env
    write_staging(bad, staging, CONTRACT_PATH)
    written = write_staging(dataclasses.replace(bad, rejected=[]), staging, CONTRACT_PATH)
    part = f"rejected_lines/part-{bad.source_file_sha256[:16]}.parquet"
    assert part in written.files_written and not written.files_removed
    # Zero rows, but typed: readers still find a file with the right columns.
    assert query(f"SELECT count(*) FROM read_parquet('{staging / part}')") == [(0,)]


def test_a_clean_file_still_writes_an_empty_rejected_part(env):
    # Without it, a pipeline that never saw a reject failed `dbt build`:
    # the rejected_lines source matched no files (found by the benchmark).
    staging, good, _ = env
    write_staging(good, staging, CONTRACT_PATH)
    assert query(f"SELECT count(*) FROM {rejected_lines_sql(staging)}") == [(0,)]


def test_partition_filter_reads_only_matching_files(env):
    staging, good, _ = env
    write_staging(good, staging, CONTRACT_PATH)
    files = query(
        f"SELECT DISTINCT filename FROM read_parquet('{staging}/sales_lines/invoice_month=*/*.parquet', "
        f"hive_partitioning = true, filename = true) WHERE invoice_month = '2011-03'"
    )
    assert len(files) == 1 and "invoice_month=2011-03" in files[0][0]


def test_staging_log_records_counts_timing_and_memory(env):
    staging, good, bad = env
    write_staging(good, staging, CONTRACT_PATH)
    write_staging(bad, staging, CONTRACT_PATH)
    entries = [json.loads(l) for l in (staging / "staging_log.jsonl").read_text().splitlines()]
    assert [(e["accepted"], e["rejected"]) for e in entries] == [(176, 0), (1, 14)]
    assert entries[1]["reject_reasons"]["invalid_invoice_date"] == 3
    assert all(e["elapsed_seconds"] >= 0 and e["peak_rss_mb"] > 0 for e in entries)
    assert not (staging / "_tmp").exists() or not any((staging / "_tmp").iterdir())
