# ADR 0014: Operations: incident drills and a runbook, rollback, benchmark, lineage, test report, real data

- **Status:** accepted
- **Date:** 2026-12-01

## Context

Milestone 9 made the pipeline run safely in one command. That says nothing about what happens when things go wrong, whether the incremental design pays for itself, or whether it works on data we didn't invent. This milestone tests the pipeline against all three, and fixes what that turned up.

## Decision

**1. Incident drills** (`python -m retail_warehouse drill`, `drills.py`). Eight incidents, each injected into a throwaway copy of the pipeline. Each drill checks that the incident is detected, applies the recovery from the runbook, and checks the pipeline is healthy again (a successful run, reconciliation passing, the expected net sales). Results: [drill_results.md](../drill_results.md).

| ID | Incident | Before this milestone |
|---|---|---|
| D1 | same file delivered twice | handled |
| D2 | source changed its layout | handled |
| D3 | sale dated 2031 (year typo) | **not detected**: the watermark jumped to 2031 in a "succeeded" run; every later delivery became pending backfill |
| D4 | run crashed half-way | recovered **silently**: the stale lock was taken over with no notice |
| D5 | a current-layer partition deleted | caught by the rebuild check, but **one check passed falsely** (the lost rows were counted as "withheld") |
| D6 | published warehouse corrupted | **no recovery**: every run failed at `schema_check`, which couldn't read the broken file |
| D7 | code change breaks a model | handled |
| D8 | a published change breaks a consumer | **no rollback command** |

**2. Fixes the drills required**

- **Staging rejects a sale timestamped after its file was received** (`invoice_after_file_received`, compared in UTC with the manifest's `ingested_at_utc`). A file can't report a sale that hasn't happened. This is a new rule in staging contract v1 (added, not changed: no existing row in our data breaks it). Files staged before it are re-checked with `stage --all`.
- **Reconciliation names each missing row on its own terms.** Awaiting backfill (month pending), superseded (current holds another version), withheld (every version had a rejected line, computed from `rejected_lines`). Anything else is **lost**, and the check fails. A difference explained by subtraction explains everything, including a loss.
- **Stale-lock takeover is a notice** (run needs attention): the pipeline repaired itself, but someone should find out why a run died.
- **An unreadable published warehouse doesn't block publishing.** The candidate has passed every check and readers already can't use the broken file, so the run compares the schema with the previous build (if readable), publishes, and notes it. A broken file is never copied over a good `retail.previous.duckdb`.
- **`rollback`** restores the previous build with one atomic rename (copied first, so the previous build stays), keeps the replaced build as `retail.rolled_back.duckdb`, takes the run lock, and logs a `rolled_back` line in `runs.jsonl`. The next `run` publishes a fresh build again.

**3. A runbook** ([runbook.md](../runbook.md)): first five minutes (exit code → `runs` → `run-status` → logs; never delete raw), then one section per drill (D1–D8) and per notice (A1–A5). A test checks every drill has a section.

**4. Benchmark** (`benchmark`, [benchmark.md](../benchmark.md)). It generates a year of synthetic history at 10k, 100k and 500k rows, plus one day's delivery with corrections. It times an incremental refresh against a full rebuild on two copies, checks the results are identical, and records every stage of an initial and a daily run.

| History | Incremental | Full | Daily run | of which dbt |
|---:|---:|---:|---:|---:|
| 10,019 | 0.05 s | 0.09 s | 5.0 s | 4.7 s |
| 500,027 | 0.19 s | 0.72 s | 7.6 s | 5.9 s |

The two refreshes produced identical rows at every size. **At this scale, incremental refresh saves half a second of a 7.6-second run**; dbt's start-up (about 5 s, almost constant) dominates. The incremental design is kept because the logic is in place and tested, and the gap grows with history (1.7× → 3.7×). But the honest conclusion is that a full rebuild every day would be fine up to at least 500k rows. The initial load's cost is Python staging (13.6 s for 500k rows), the next thing to optimise if data grows.

**5. Lineage** (`lineage`, [lineage.md](../lineage.md)), **generated, not drawn**. Models and sources come from dbt's manifest (`dbt parse`), the Python layers are fixed, and consumers come from table names in `report.py` and `sql/`. It includes a column trace for net sales whose columns are checked against the contracts and model definitions. A test fails if the committed file is out of date.

**6. Test report** (`test-report`, [test_report.md](../test_report.md)), from pytest's JUnit XML and the latest run's dbt results. Tests are grouped by area, with every dbt warning and why it's expected, the checks that aren't tests (reconciliation, schema check, drills, benchmark), and **known gaps**.

**7. Optional real data** (`fetch-uci`, `uci.py`). The UCI Online Retail zip is downloaded, or a local copy used, and its `.xlsx` is read with the standard library only (zip + XML), so there's no new dependency. The first 50,000 rows are written as CSV in the `online_retail_raw` layout, into a **separate** data folder (`data/uci/`, gitignored). Spreadsheet types are undone carefully:
- dates are Excel serial numbers, rounded to the second;
- prices use the shortest text that round-trips the float (`2.5499999999999998` → `2.55`), so no rounding is invented;
- whole numbers lose their `.0`.

The CSV is written to a temp name and renamed, so the inbox never holds a half-written file.

## What the benchmark and real data found

- **A delivery with no rejected rows broke `dbt build`.** dbt's `rejected_lines` source matched no files, because staging deleted empty reject files. Every fixture so far had included the malformed file. Staging now always writes a rejected part per source file, possibly with 0 rows, which also records "checked, no rejects".
- **A pipeline without the customer-change feed broke `dbt build`** for the same reason: a glob matching nothing is an error in DuckDB, even in a list of globs. `dbt_runner` now points the source at a committed header-only CSV (`dbt/empty_inputs/`) when no feed file exists.
- **Relative paths sent dbt's results to the wrong folder.** dbt resolves `--target-path` against its own project folder. The runner now resolves all paths first.
- **The report said "Synthetic data" on real data.** The banner now comes from the manifest's `source_synthetic` and `source_attribution`, and warns if the two kinds are mixed.
- **The comparison was wrong, not the pipeline:** the first benchmark said incremental ≠ full, because `ingestion_id` contains the ingestion time. Compared without it, they're identical (the same lesson as Milestone 3).
- **Real data, 50,000 rows (1 Dec 2010 – 9 Jan 2011):**
  - 0 rejected, 36% without a customer, 85 negative quantities without a C prefix, 297 zero prices;
  - published in 5.2 s, every reconciliation check passing, net sales £840,620.50.
- **Not fixed, a business decision (Milestone 10 review):** 8 `AMAZONFEE` lines on C invoices (−£86,126) are counted as *cancellations*. That's 75% of the cancellation value; product cancellations alone are −£22,373, so the cancellation rate shown (12.7%) would be about 2.5% for products. Codes like `DCGS0076` (a lamp) and `GIFT_0001_50` (gift vouchers) fall into "service charges". The synthetic data never had a non-product C line.

## Consequences

- `python -m retail_warehouse drill` takes about 80 s; four drills (D3, D5, D6, D8) are in the default test suite, the others only in `drill`.
- The staging contract gained a reject reason without a version bump. Acceptable here: it only rejects rows that can't be true. A rule that could reject previously valid data would need v2.
- `benchmark` measures but never fails on a slowdown; peak memory is the benchmark process's peak so far.
- Real data stays optional and out of git; its attribution is in every manifest record and on the report.
