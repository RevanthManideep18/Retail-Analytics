# Learning journal

All results are from real runs. Environment: macOS 27.0.1, Apple M5, 16 GB RAM (the brief says M3 / 8 GB; the design still targets 8 GB), Python 3.14.6.

## Milestone 1: raw landing (2026-11-30)

**Setup checks**

- Official sources checked: dbt Python compatibility matrix, dbt install and v2 upgrade guides, PyPI for dbt-core and dbt-duckdb, dbt-duckdb release notes, pip `lock` docs, and the UCI dataset page. Decisions are in ADR 0001 and ADR 0002.
- Installed 64 locked packages with `--require-hashes` in 18.7 s.
- dbt smoke test: dbt 1.12.7 + dbt-duckdb 1.11.1 + DuckDB 1.5.5 built a model from Parquet; 3/3 passed; money stayed `DECIMAL`.

**Decisions**

- The raw layer is content-addressed, append-only and read-only (ADR 0003).
- Raw stores text only; parsing and rules wait for staging.
- The synthetic fixture uses invoice numbers 900001+, customer IDs 90001+ and "SYNTHETIC" in every description, so it can never be confused with the real UCI data.

**What we saw in the data**

- Fixture v1: 176 rows, 78 invoices, 17 scenarios. SHA-256 `7a87276f…`, identical across two generations.
- DuckDB's automatic type guessing chose `UnitPrice DOUBLE` and `CustomerID DOUBLE` (the latter because of `"90008.0"`). Staging must declare types itself, not trust detection.
- `3 × 1.255` as DOUBLE gives `3.7649999999999997`; as DECIMAL, `3.765`. `0.1 + 0.2 = 0.3` is `false` in floating point.
- `(InvoiceNo, StockCode)` isn't unique: invoice 900002 has product 90003 three times (quantities 10, 10, 4). Two of those lines are identical, a *genuine repeated line*.
- Counts: 30 lines without a customer, 3 negative quantities, 3 prices ≤ 0, 2 cancellation lines, 1 adjustment (`A` prefix).
- **Surprise:** storing files under `sha256=<hash>/` made DuckDB add a `sha256` column (Hive partition detection). Renamed to `sha256-<hash>/` and added a test.
- The UCI page reports "missing values: none", yet the real file has empty `CustomerID`s. Metadata can be wrong; check the data itself.

**Result:** 21 tests passed. Ingest → accepted; re-ingest → `duplicate_ingestion` with no second copy; `verify-raw` OK.

**Review (learner's answers):**

- *Why keep a file with an unknown schema?* The raw layer preserves what arrived; it doesn't judge validity. The bytes are evidence for inspecting schema changes, fixing the parser and replaying later without asking the source to resend. The file is recorded as unrecognized and kept out of staging. Added in discussion: sources often can't resend, and production raw layers need a retention policy for sensitive data.
- *Why not remove identical lines?* They may be two real transaction lines; removing one undercounts. Give each a distinct identity, such as file hash + row number. A re-sent file is different: its hash shows those exact bytes were already processed. Added in discussion: use the CSV record number, not the text line number, and a corrected file changes the hash, so a separate business key is needed.
- The learner skipped the hands-on exercise.

## Milestone 2: contracts and row identity (2026-11-30)

**Decisions**

- Staging contract `contracts/sales_line_staging.v1.json`: column types, 12 reject reasons, 13 flags, thresholds. Contracts now declare their `layer`.
- Timestamps: UK local wall-clock assumption, with spring gap and autumn overlap resolved with `fold=0` and flagged (ADR 0004).
- Two identities: `source_row_id` (file hash + record number) and `line_key` (invoice | stock code | occurrence) (ADR 0005). This is the learner's Milestone 1 answer, refined.
- Money: Decimal from text, at most 3 decimals, negative only on `A` invoices, no rounding in staging (ADR 0006).
- Reject versus flag: reject when a value can't be trusted; flag when it's valid but notable. A missing customer is a flag (the sale happened); a malformed customer ID (`ABC12`) is a reject.
- Added a second synthetic file, `online_retail_synthetic_malformed_v1.csv` (15 rows), because fixture v1 has no invalid rows, so the reject path needed a real file.

**What we saw**

- Fixture v1: 176 → 176 accepted, 0 rejected. Flags: missing_customer 30, non_product_line 3, price_outlier 2, quantity_outlier 2, zero_price 2, plus one each of ambiguous_local_time, nonexistent_local_time, customer_id_float_suffix, missing_description, negative_quantity_without_cancellation, stock_code_normalized and text_trimmed.
- Malformed fixture: 15 → 1 accepted (control row), 14 rejected, covering all 12 reject reasons. Record 15 alone had 4+ reasons.
- Invoice 900002 records 4, 5 and 6 got IDs `7a87276f06db78c7-0000004…6` and keys `900002|90003|1…3`.
- `3 × 1.255` staged as exactly `3.765`. Sales total 80,499.755; cancellations −68,010.950; one adjustment −1,500.000. The 80,000-unit candle pair dominates both, a preview of why reporting rules matter.
- 2011-03-27 01:30 local → 01:30 UTC (flagged nonexistent); 2011-10-30 01:30 local → 00:30 UTC (flagged ambiguous).
- Re-staging produced byte-identical output.
- **Bug found:** after adding the staging contract, 17 ingestion tests failed, because the raw layer loaded every contract file. Fixed by giving contracts an explicit `layer`.

**Result:** 50 tests passed (29 new).

**Review (learner's answers):**

- *Missing customer vs `ABC12`:* a missing ID can still be a valid transaction, so keep and flag it, and later link it to an "unknown customer" dimension row. `ABC12` breaks the ID format, so reject it from staging so it can't create a bogus customer or join wrongly; raw keeps the original for investigation. Correct.
- *Day-first date:* reject only if the format breaks the contract, not merely because it isn't ISO. If the contract declared day-first, `10/12/2010 09:08` should parse as 10 December. Correct in principle. Added in discussion: the rule is already built. `timestamp_format` in `sales_line_staging.v1.json` is `%Y-%m-%d %H:%M:%S`, so the rejection is contract-driven, and changing the format means a new contract version. The real danger is a *mix* of formats in one source, where `10/12` can't be told apart from `12/10`.
- The learner skipped the hands-on exercise.

## Milestone 3: partitioned Parquet staging (2026-11-30)

**Decisions** (ADR 0007)

- One Parquet file per (month, source file), under Hive-style `invoice_month=YYYY-MM/` folders. Re-staging replaces only that source's parts.
- Partition by month, not day, to avoid the small files problem.
- Rejects get their own Parquet file per source, with the original text as JSON.
- Parquet column types come from the staging contract.
- Typed hand-off through JSON Lines + `read_json(columns=…)` instead of `executemany`.
- `memory_limit = '2GB'` per DuckDB connection; peak RSS and elapsed time are logged per source.

**What we measured and saw**

- 50,000-row load: `executemany` 42.25 s vs `read_json` 0.02 s, identical tables.
- DuckDB 1.5.5 writes byte-identical Parquet for identical input.
- Staged fixture v1 into 4 months (2010-12 = 109, 2011-01 = 65, 2011-03 = 1, 2011-10 = 1). The malformed file added 1 December row and 14 rejects. December has 2 part files.
- Re-staging both sources: byte-identical files, 177 rows (not doubled).
- Reconciliation: sales 174 lines / 80,502.305 = Milestone 2's 173 / 80,499.755 + the control row's 2.550.
- Pruning: `EXPLAIN ANALYZE` read 5 files without a filter and 1 with `invoice_month = '2011-03'`.
- Parquet (24,863 bytes in 6 files) was larger than the CSVs (16,437 bytes): per-file overhead at tiny scale.
- Staging took about 0.02 s per source; peak RSS about 60 MiB.

**Result:** 60 tests passed (10 new). The test run was interrupted once (exit code 137) and passed in 0.82 s when re-run.

**Review (learner's answers, given after Milestone 4):**

- *Small files:* each Parquet file carries fixed overhead (schema, footer metadata, compression structures), which outweighs columnar compression when a file holds a few rows; that explains 24,863 vs 16,437 bytes. Many files also slow queries: the engine must list, open and read metadata for each and plan the scan. Daily files fit when each day still produces reasonably sized files and reports filter or reprocess by day; otherwise use monthly files or periodic compaction. Correct.
  - Added in discussion: a common rule of thumb is files of roughly 100 MB to 1 GB. Even the full UCI dataset (about 50,000 rows here) is a few MB in total, so monthly is already generous at this scale.
- *Two versions of December:* summing the folder counts both versions: lines present in both are double counted, and old values sit alongside corrected ones. Keeping the latest needs a way to know which records are the same logical data and which version is newer: a stable line identifier, version ordering, and a rule for removed lines; invoice + product isn't unique when a product repeats. Milestone 4 instead treats each file as a snapshot of an invoice and keeps the latest snapshot, which needs only the invoice ID and reliable ordering. Correct.
  - Added in discussion: lines *removed* by a correction are the subtle case, since they would still be counted from the old file. Reliable ordering here means manifest order, not file timestamps.
- *Why keep every staging version?* Staging keeps earlier and rejected versions, so corrections are auditable (what was sent, when, old vs new), unexpected totals can be investigated, and the current layer can be rebuilt if its rules change. The current layer answers "what should reports use now?"; staging keeps the evidence behind that answer. Correct.
  - Added in discussion: the *original* evidence is raw (exact bytes, never edited). Staging is a typed, derived copy that can be regenerated from raw. It's worth keeping because rebuilding or comparing versions is a fast SQL query rather than a re-parse of every CSV.
- The learner skipped the hands-on exercise.

## Milestone 4: incremental loads (2026-12-01)

**Decisions** (ADR 0008)

- New `current` layer: the latest version of every invoice, one Parquet file per month.
- Corrections replace **whole invoices**, not single lines. Matching lines by `line_key` can't express a deleted line. The newest file (manifest order) owns the invoice, even if its line was rejected: a visible gap beats silently serving the old version.
- Incremental refresh: watermark (latest invoice date published) minus a 7-day lookback, rounded down to the month.
- Changes before the window become **pending backfill**: remembered in `_state.json`, printed every run, exit code 3. Fixed by a bounded `--backfill-from/--backfill-to` (≤ 24 months).
- `verify-current` compares published rows with a full rebuild, every column.
- `stage` now skips files already staged (`--all` re-stages).
- State is saved *after* the month files, so a crash means redoing work, never losing it.

**What we saw**

- First refresh: full, 4 months, 177 rows, watermark 2011-10-30.
- Delivery 01: rebuilt only 2011-10 and 2011-11 (window from 2011-10-23). The late 28 Oct sale was caught by the lookback. Other months' files were byte-for-byte untouched.
- Delivery 02: three corrections described line by line (900001: candle 12 → 24, cake stand removed; 900602: 5 → 15). 900602 was inside the window and published at once; 900001 (Dec 2010) and the 15 Jan 2011 sale were outside it, so they became pending backfill for 2010-12 and 2011-01.
- **The surprise:** before the backfill, Dec + Jan had 175 rows both published and expected, so a row count check passes. But the amounts were off by £11.70 (Dec) and £8.85 (Jan). Only the row-by-row comparison caught it.
- After the backfill, `verify-current`: identical to a full rebuild.
- Each refresh: 0.03–0.05 s, peak ≈ 87 MiB.
- **Test mistake:** I expected incremental + backfill to be byte-identical to a full rebuild in a separate folder. It isn't, because `ingestion_id` contains the ingestion time. Every other column matched; byte-identity holds within one pipeline.
- Cleanup: the glossary had the M1–M2 rows duplicated; removed.

**Result:** 80 tests passed (20 new, after the review change).

**Review (learner's answers):**

- *Lookback size:* a small window makes each run cheaper and faster but leaves older late rows and corrections missing or stale until a backfill. A large one catches more but makes every routine run slower and costlier, and still has a cutoff. `--full` removes the time cutoff only for data the rebuild can still read; it can't recover a deleted source record. Pick the routine window from *observed* arrival and correction delays, use bounded backfills for older periods, and compare against a rebuild now and then to catch drift. Correct and complete.
- *Rejected corrections:* argued **against** our rule. An invalid replacement (`"four"`) doesn't prove the original valid line should disappear. Default should be: keep the last accepted version, mark the invoice as having an *unresolved correction*, quarantine the rejected line. Which outcome is worse depends on use: for totals and reconciliation, a silently missing invoice understates activity; for decisions that depend on the corrected value, stale is worse. What matters most is that the unresolved state is visible. If the business defines any correction as a replacement or void, hiding is right, but that rule must be explicit. Alert the data steward or finance ops with invoice, file and line, reason, prior value and arrival time; show consumers an unresolved-corrections indicator; escalate past a service window.
  - Mentor note: this exposed a real gap. ADR 0008 stated the rule, but when it hid an invoice nothing marked it as unresolved: no state entry, no exit code, no alert.
  - **Changed as a result:** the newest *valid* version is published; a newer version with a rejected line becomes an *unresolved correction* (state entry with invoice, files, arrival time, record numbers, reasons; exit code 3), cleared automatically when a valid version arrives. ADR 0008 revised.
  - **Bug found while building it:** when the valid fix arrived, the correction was described as "added" instead of "changed 4 → 6", because "previous version" meant the newest *processed* file, which was the invalid one. It has to be the newest *published* (valid) one. Caught by a test.
- The learner skipped the hands-on exercise.

**Next:** Milestone 5, dbt foundations: sources, staging models, tests and contracts on top of the current layer.

## Milestone 5: dbt foundations (2026-12-01)

**Decisions** (ADR 0009)

- `dbt/` project; warehouse at `data/warehouse/retail.duckdb`. Run through `python -m retail_warehouse dbt …`, which passes absolute paths as environment variables and keeps dbt offline.
- Sources read Parquet directly (`external_location`): `current.sales_lines` and `staging.rejected_lines`.
- Two thin staging views with enforced contracts. A pytest test keeps the dbt contract equal to the JSON staging contract.
- Tests in layers: built-in, our own `expression_is_true` (NULL counts as failure), two singular tests for the Milestone 4 rules, a unit test, and a `warn`-level test for missing customers.

**What we saw**

- Real build: PASS=30, WARN=1 (30 sales without a customer), ERROR=0. dbt's work took 0.6 s, 3.8 s with startup; peak ≈ 200 MiB.
- First attempt: the unit test errored, and dbt **skipped all 22 checks downstream** of `stg_sales_lines`. dbt couldn't build mock input because a Parquet source has no table to read columns from. Fixed with typed SQL input.
- Breaking things on purpose (pytest): a second copy of invoice 900002 failed `assert_one_version_per_invoice` and `unique line_key`, but **`unique source_row_id` passed**, because each copy has its own row ID. A type change (`quantity::bigint`) was stopped by the contract.
- **The big one:** with the Milestone 4 backfill pending (December stale by £11.70), **all 31 dbt checks passed**. `verify-current` caught it. Rule tests can't see what's missing; that needs reconciliation (Milestone 8).
- Gotcha: dbt-duckdb keeps its connection open in-process, so opening the same file `read_only` in that process fails.

**Result:** 84 tests passed (4 new pytest tests; dbt itself runs 31 checks).

**Review (learner's answers, given after Milestone 7):**

- *Views vs tables:* a view reflects the Parquet files on every query and suits cheap queries; a table stores the result, so it's faster and consistent until rebuilt, and suits expensive or frequently queried models. Risk: a table goes stale. Backfill December's Parquet without re-running `dbt build` and reports still show the old data. The workflow must rebuild affected models after backfills and show when the warehouse was last built. Correct.
  - Added in discussion: views have the opposite risk: they change under a reader mid-analysis, so two queries minutes apart can disagree. Milestone 9's runner will chain `refresh-current` and `dbt build` so the two can't drift, and record a build time (freshness).
- *Catching a sudden jump:* test the missing-customer rate against a baseline instead of failing on any missing ID; 17% passes, 60% fails. Derive the limit from recent history or the usual range, with a minimum row count so a small batch doesn't give a misleading percentage. The threshold comes from historical data and business tolerance, including normal variation and seasonality, not from catching one example. The failure should report rate, count, comparison period and affected source or dates. Correct.
  - Added in discussion: measuring the rate per delivery file (ingestion) as well as per month pins a jump on one bad delivery. This is what "data observability" tools automate.
- The learner skipped the hands-on exercise.

## Milestone 6: dimensional model (2026-12-01)

**Decisions** (ADR 0010)

- Star schema in `main_warehouse`, all tables: `dim_date` (one day, whole months, including days without sales), `dim_product` (one stock code), `fct_sales_lines` (same grain as staging).
- Product key = `md5(stock_code)`, not `row_number()`, so keys survive new products arriving.
- Description rule: most frequent description on real sales, ties to the most recent, blanks ignored.
- Five line categories; each line's amount lands in exactly one of five measures, which add up to `line_amount`.
- Cancellations stay negative on their own date (no link to the original sale). Amounts exact in the fact; totals rounded to pence once, in reports.
- Tables, not views: rebuilt in full on every `dbt build`, so a backfill is picked up next build. This half-answers Milestone 5's question 1.

**What we saw**

- 365 days in `dim_date`, 313 of them without sales.
- 90007's description is "GLASS STAR CANDLE", not "damaged"; 90001's blank line is ignored.
- Categories: 176 product-sale lines £75,531.865; 2 service charges £5,053.990; 2 cancellations −£68,010.950; 1 bad-debt adjustment −£1,500; 1 stock adjustment £0.
- December: £72,856 gross product sales, £68,011 cancelled. Gross alone overstates December about eightfold.
- Rounding: 1,000 lines of 3 × £1.255 → £3,765.00 rounded once, £3,770.00 rounded per line.
- **Fan-out experiment:** making `dim_product` one row per (code, description) gave 90007 two rows. `dbt build` stopped before building the fact (its `unique` test failed first). With `dbt run` then `dbt test`, the fact *was* built with duplicated lines; reconciliation and `unique sales_line_key` failed, but the `relationships` test **passed**, since every key still resolved.
- Gotcha: `days` is a reserved word in DuckDB; `count(*) days` is a syntax error.
- Build: 5 models, 53 data tests, 2 unit tests; 1.2 s of dbt work, 3.5 s total, peak ≈ 236 MiB.

**Result:** 87 tests passed (3 new pytest tests; dbt runs 60 checks).

**Review (learner's answers, given after Milestone 7):**

- *Cancellation dating:* by event date, December shows the £500 sale and January the −£500 cancellation; December stays as reported. Finance may want it attributed back to December for the net result of the sale period (period close, revenue adjustments). That needs a reliable link to the original sale, ideally invoice and line ID, with amounts and dates; matching by customer, product or amount can pick the wrong sale. Correct.
  - Added in discussion: both views can coexist as separate measures (by event date, by sale period) once a link exists. Which one a report uses is a definition the marts must state (Milestone 8).
- *Customer keys when a version's start moves:* `md5(customer_id | valid_from)` changes when 90002's start moves from Dec 3 to Dec 4. Facts on that version get the new key when the fact is rebuilt; a sale on Dec 3 would move to the prior version; later sales keep the same attributes but a new key. Fine when dimension and fact rebuild together (keys stay consistent, version-level groupings may change); a problem for anything downstream that keeps old keys and isn't refreshed. Correct and precise.
  - Added in discussion: in the fixture 90002 has no Dec 3 sale (Dec 1 and Dec 5), so only the Dec 5 sale's key changes. "Downstream that keeps old keys" includes exports, BI caches and ML feature tables, which is why keys are best treated as internal to one build and joined on natural keys plus time outside it.
- The learner skipped the hands-on exercise.

## Milestone 7: SCD Type 2 customers (2026-12-01)

**Decisions** (ADR 0011)

- A second raw source: a synthetic customer change feed (country, segment from a UTC instant). Same `ingest` command, new contract; Python `stage` now handles sales files only.
- dbt reads the feed through the manifest (only `accepted` files), never by globbing.
- Feed times must be UTC with an explicit `Z`; naive times are rejected.
- `dim_customer` is rebuilt from the full history each run: duplicates once, newest file wins per instant, no-op changes dropped, late events slotted in.
- Half-open UTC intervals. First version from 1900 (covers early sales; *revised after review, see below*), last to 9999. Inferred members for customers missing from the feed; one unknown member for sales without a customer.
- `customer_key = md5(customer_id | valid_from)`: the answer to Milestone 6's question 2.

**What we saw**

- 90001: UK, then France from Dec 20 12:00 UTC. Sales Dec 1–10 join the UK version, Dec 22 on the France version.
- 90006: France → Netherlands → Belgium, although the Netherlands event arrived last.
- 90007: file 02 corrected file 01's wholesale change away, leaving one version. 90003's no-op and 90005's duplicate added nothing. 90012 inferred. 2 feed rows rejected (`ABC12`, a naive timestamp).
- As was vs as is: £46.80 moves from retail to wholesale (90002's Dec 1 sale).
- The fact still has 182 lines; 30 on the unknown customer.
- **Overlap experiment:** versions overlapping by 7 days duplicated 90001's Dec 22 and 25 sales. The overlap test and reconciliation failed; `unique customer_key` passed.
- **Gotcha:** my ad-hoc query showed `1899-12-31 18:00` for 1900-01-01 UTC, because the session used the Mac's local zone (US Central). Data fine; display in the session's zone.
- Build: 7 models, 67 data tests, 3 unit tests; 1.4 s dbt, 3.8 s total, peak ≈ 251 MiB.

**Result:** 92 tests passed (5 new).

**Review (learner's answers):**

- *Early sales stretched back to 1900:* this assumes the first observed attributes were true before they were observed. Wrong if the customer changed before January, or if the January record itself was incomplete or wrong; then 90011's December purchases get misleading attributes. Alternative: start the first version when it's actually known to apply, and give earlier sales an "unknown / not yet known" customer record; reports keep the sales but show less detail. If there's reliable evidence of when the attributes took effect, use that date, never the first time they appeared in the data. Correct.
  - Added in discussion: a middle ground is a per-customer "not yet known" version (customer ID kept, attributes unknown, from 1900 to the first record). Sending those sales to the single global unknown member would also lose *who* bought, so customer counts and per-customer reports would break.
  - **Changed as a result:** every feed customer now starts with a not-yet-known version; the first real version starts at its recorded instant. A new `warn` test reports sales on not-yet-known versions: 90011's 4 December invoices (10 lines, £398.60). ADR 0011 revised. dbt: 74 PASS, 4 WARN.
- *Rebuild vs incremental:* a full rebuild can change last quarter's report: totals if transaction data changed, or reclassification across customer attributes if history changed. Tell the report owner and finance users that a published period changed, with reason and before/after impact. Append-only incremental usually leaves the old report unchanged, so it can disagree with a fresh run, or double count if the new version doesn't supersede the old. Append-only is good for preserving what was received, but reports still need rules for resolving versions and for whether past periods are restated or left as published. Correct.
  - Added in discussion: "restate vs leave as published" is often a finance policy: closed periods stay closed, and corrections post as adjustments in the current period. Supporting both views needs **bitemporal** history: when a fact was *true* (valid time) and when we *learned* it (recorded time). We keep the first; the manifest's `ingested_at_utc` has the raw material for the second.
- The learner skipped the hands-on exercise.

## Milestone 8: marts, reconciliation, SQL examples, report (2026-12-01)

**Decisions** (ADR 0012)

- Net sales = product sales + service charges + cancellations, written once as a dbt macro; bad-debt adjustments excluded. Totals rounded to pence once, half away from zero.
- Four marts: daily and monthly sales (every day and month, zeros included), product × month, customer summary. Customers counted by ID, not key. Empty rates are NULL, not 0%.
- `reconcile`: raw − rejected = staged − superseded − withheld = current = fact → marts, from the stored data itself. Catches unstaged files and stale builds.
- Seven SQL examples in `sql/`, each tested. `report` writes `reports/retail_report.md`; a failed reconciliation puts a warning on top and exits 1.

**What we saw**

- 200 raw records → 14 rejected → 186 staged → 4 superseded → 182 current = fact. Net sales £12,574.91 = £11,074.91 of all lines + £1,500 excluded bad debt.
- December: 93% cancellation rate. Top line by net sales is one £4,999.99 manual entry, so the report lists service lines separately. 90007 sold 80,319 units but nets £272.
- 12 customers, 17 customer keys: counting keys would overcount by 5.
- Segment `unknown` differs by £398.60 between as was and as is: 90011's December sales.
- Weekdays average £40.80 net per calendar day, weekends £18.53 (days without sales count as zero).
- **Rounding bug, found by reading the report:** headline £12,574.91, reconciliation £12,574.90. Exact 12,574.905; DuckDB rounds half away from zero, Python's `f"{x:.2f}"` half to even. Fixed in `report.gbp()`, pinned by tests.
- **Stale warehouse test:** new sales reached `current` without `dbt build`; `reconcile` failed "warehouse is stale", the report got its warning; after `dbt build` all passed. That's the learner's Milestone 5 answer, implemented.
- Smaller gotchas: a `USING` join after an `ON` join is ambiguous in DuckDB; `sum()` of integers is `HUGEINT`; my quick script split SQL files on `;` inside comments; one variable name reused for a list and a total.
- Build: 11 models, 80 data tests, 3 unit tests; 1.6 s dbt, 3.6 s total, peak ≈ 272 MiB. Report 0.2 s.

**Result:** 111 tests passed (19 new). Shared test pipeline moved to `tests/pipeline_helpers.py`.

**Review (learner's answers):**

- *Bad-debt write-off in net sales:* assuming the goods were delivered and payment was expected at sale, the sales manager is closer on revenue: under IFRS 15 revenue reflects goods transferred and the consideration expected; a later credit loss is accounted for separately (IFRS 9), and written off when there's no reasonable expectation of recovery. Finance is right that the money won't be collected, but that doesn't usually undo the sale, unless collection was already unlikely when the contract was made (IFRS 15's collectability test). Give both teams their number from one reconciled set of transactions with a clear bridge: revenue includes the sale, bad-debt expense shows the £1,500 separately, and any write-off-adjusted sales KPI is a *named* measure with the adjustment shown. Agree what "net sales" means in the metric definition. Correct, and well argued.
  - Mentor note: my question was framed confusingly. "We exclude the write-off" means the −£1,500 is *not* subtracted, so our net sales already keeps the sale, which is the learner's recommended treatment. `excluded_adjustments_gbp` and the report's "Bad-debt adjustments (excluded from net sales)" line are the separate bad-debt figure in the bridge. What's missing is the learner's third item: a named, write-off-adjusted measure.
  - **Changed as a result:** added `net_sales_after_bad_debt` (macro, monthly mart column, bridge test) and a bridge in the report's headline: net sales £12,574.91 + bad-debt write-offs −£1,500.00 = net sales after bad debt £11,074.91. December: £9,898.91 → £8,398.91. ADR 0012 updated.
  - Added in discussion: in the synthetic fixture the `A900007` write-off isn't linked to any sale, so it can't be attributed to the sale it relates to (the same missing-link problem as cancellations).
- *What reconciliation can't prove:* no; if the source sends 90% of December and the received files are internally consistent, every downstream check passes. They prove the received data was processed correctly, not that the source sent the full population. Ask the source for: a source-generated control report (invoice count and totals by period, entity, currency); a manifest with batch ID, period covered, file count, row count and checksum; the invoice IDs in the extract, or sequence ranges with gap and duplicate indicators; and the extract's scope and cutoff (filters, timestamp, late invoices, cancellations, credit notes, full vs incremental). Correct and thorough.
  - Added in discussion: without source cooperation, weaker signals exist: gaps in the invoice number sequence, a sudden drop against the usual daily volume (the Milestone 5 baseline idea), or comparison with an independent system such as payments received.
- The learner skipped the hands-on exercise.

## Milestone 9: the runner (2026-12-01)

**Decisions** (ADR 0013)

- One `run` command: ingest → stage → refresh_current → dbt_build → reconcile → schema_check → publish → report. Files arrive through `data/inbox/<source>/`.
- Run records in `data/runs/`: `run.json` per run (rewritten after every stage), `runs.jsonl`, `metrics.jsonl`, `schema_changes.jsonl`.
- Retries only for transient errors (3 attempts, backoff 1 s, 2 s, 4 s); data and contract failures fail at once.
- dbt builds a candidate database in a separate process; reconcile and the schema check run against it; publish is one atomic rename, with the old file kept as `retail.previous.duckdb`.
- Removed or retyped mart columns block publishing unless `--allow-schema-change`. Added columns are logged.
- A lock file with the PID prevents two runs; a stale lock is taken over.
- Exit codes: 0 succeeded, 3 needs attention (published), 1 failed (nothing published).

**What we saw**

- Simulated four days: initial files; delivery 01; delivery 02; an operator backfill.
- **Design gap found by the simulation:** on day 3 the run *failed* at reconcile, because "current = full rebuild" failed while a backfill was pending, so November's new sales weren't published at all. But a pending backfill is a named, recorded difference. Changed: differences only in pending-backfill months are explained; the run publishes and needs attention (exit 3). Any other differing month still fails.
- Day 3 published net sales £12,577.76 (December not yet corrected); after the backfill, £12,574.91.
- Breaking a contract in a copy of the dbt project: the run failed at `dbt_build`, the published warehouse and report were byte-for-byte unchanged, and the candidate was kept for debugging.
- Dropping `days_in_month` from `mart_sales_monthly`: blocked at `schema_check`; with `--allow-schema-change`, published, logged, run needs attention.
- Real run: 4.8 s, of which dbt 4.6 s (mostly startup). Fresh candidates keep the warehouse at 2.6 MB, against 5.3 MB for the file rebuilt in place.

**Result:** 123 tests passed (11 new).

**Review (learner's answers, given after Milestone 10):**

- *Retry or not:* (a) a locked warehouse file: retry, since the lock may clear when the query closes; fail and alert after the allowed attempts. (b) `unique line_key` fails: don't retry; the same input still has duplicate keys, and the data or transformation needs fixing. (c) Disk full: don't retry automatically; retry only after space is cleared or added. (d) A half-written source file: a retry might work once the copy finishes, but the inbox shouldn't see it early: copy to a staging location or temporary name, then atomically rename it into the watched inbox; a separate ready marker also works. Correct on all four.
  - Mentor note on (c): the runner already treats `OSError` as permanent, as answered. One way to fill the disk is self-inflicted: failed candidates accumulate in `data/warehouse/candidates/` (ADR 0013 consequences). A retention rule would remove that cause.
  - Mentor note on (d): `fetch-uci` already does this (it writes `.csv.tmp`, then renames), and the runner only picks up `*.csv`, so the convention works today. But nothing stops an outside copier writing `file.csv` directly. The worst case isn't a malformed last row (rejected as `wrong_field_count`) but a row cut inside a number: `12` becomes `1`, a *valid but wrong* row. Defences, from weakest to strongest: skip files modified in the last N seconds; a ready marker; the source's own row count and checksum (the learner's Milestone 8 answer), which also prove the file is complete.
- *Needs attention vs failed:* (a) block despite reconciling: a breaking mart schema change makes the output unusable for consumers even if every total matches. (b) publish despite a clear problem: unclassified codes below the 1% threshold, flagged for attention. (c) Block when the problem makes the output unsafe, invalid or incompatible to publish; allow publishing when the issue is bounded and the output stays usable, while clearly flagging it. Numeric reconciliation alone doesn't establish that an output is safe. Correct; the last sentence is the key insight.
  - Mentor note: another example of (a) that we currently *don't* block: synthetic and real rows mixed in one warehouse. Every total reconciles, the report only shows a warning banner, and the numbers mean nothing. Others: a time-zone bug that moves every sale by an hour (totals match, daily figures are wrong), or test data loaded into production.
  - Mentor note on (c): blocking isn't free either: readers keep the previous build, which is stale. So the question is relative: **is the new build worse for a reader than the one already published?** Bounded and labelled problems (a pending backfill, a small unclassified amount) make it better than stale; unusable or misleading output makes it worse.
- **Changed as a result** (ADR 0013, revised):
  - The inbox leaves files changed in the last 60 seconds for the next run (`--settle-seconds`, `still_arriving` metric) and ignores dotfiles; writers copy to a temporary name and rename. Runbook A9.
  - Synthetic and real sales rows mixed in one warehouse now fail reconciliation, so nothing is published (runbook A8); before, only the report's banner warned.
  - Failed candidates are pruned to the newest 3 at the end of every run.
  - Noted, not built: there's no way to retract a raw ingestion, so recovering from a mixed load means rebuilding that data folder from its source files. *(Built later: `retract`, ADR 0018.)*

## Milestone 10: operations: drills, runbook, benchmark, lineage, test report, real data (2026-12-01)

**Decisions** (ADR 0014)

- `drill`: 8 incidents injected into throwaway copies; each must be detected, then recovered with the runbook's steps, then verified healthy. [Runbook](runbook.md) with first-five-minutes triage and one section per incident and notice.
- `rollback`: the previous build back in one atomic rename; the replaced build kept.
- `benchmark`: generated history at 10k / 100k / 500k rows; incremental vs full refresh, checked identical; every stage timed.
- `lineage`: generated from dbt's manifest + the Python layers + table names in `report.py` and `sql/`; a checked net-sales column trace; a test fails if the committed file is stale.
- `test-report`: pytest JUnit XML + the latest dbt results, by area, warnings explained, known gaps listed.
- `fetch-uci`: the real dataset's workbook read with the standard library, first 50,000 rows into a separate data folder.

**What we saw**

- **Drills found four real gaps:**
  - D3: a sale dated 2031 moved the watermark to 2031 in a run that said `succeeded`; every later delivery would have been pending backfill. Now staging rejects a sale timestamped after its file arrived.
  - D5: after deleting a current partition, "withheld 110 rows, explained exactly" passed. Withheld was a remainder, and a remainder explains anything. Each missing row is now classified on its own terms; the rest is **lost** and fails.
  - D6: a corrupted published warehouse made every run fail at the schema check, so the fix could never be published. Now the checked candidate is published, and a broken file never overwrites the good previous build.
  - D4 recovered silently and D8 had no rollback; both fixed.
- **Benchmark:** at 500k rows, incremental 0.19 s vs full 0.72 s, identical rows. The daily run takes 7.6 s, of which dbt is 5.9 s (mostly fixed start-up). At this scale incremental saves half a second; the initial load's real cost is Python staging (13.6 s).
- **Empty inputs broke dbt twice:** a delivery with zero rejects (dbt's rejected-lines source matched no files) and a pipeline without the customer feed. Our fixtures always had both, so no test had ever seen "none".
- **First benchmark said incremental ≠ full:** my comparison included `ingestion_id`, which contains the ingestion time. The Milestone 3 lesson, met again.
- **Real data (50,000 rows, 1 Dec 2010 – 9 Jan 2011):** 0 rejected, 36% without a customer, net sales £840,620.50, 5.2 s. It found:
  - the report said "Synthetic data" (now from the manifest, with attribution);
  - a relative `--runs-root` sent dbt's results into the dbt folder (paths now resolved);
  - **8 AMAZONFEE lines on C invoices are 75% of the cancellation value** (−£86,126 of −£114,726); the product-only cancellation rate would be about 2.5%, not 12.7%. Left for the learner to decide (review question).

**Result:** 144 tests passed (21 new); drills 8/8; dbt 80 pass, 4 expected warnings.

**Review (learner's answers):**

- *What counts as a cancellation:* the `C` prefix and the stock code answer different questions: classify the **document type** (sale, cancellation, adjustment) and the **line type** (product, fee, voucher…) separately. `AMAZONFEE` is a marketplace fee or fee credit: on a C invoice it's a fee adjustment, not a product cancellation. Gift vouchers are stored value: a liability when issued, revenue when redeemed for goods; neither a product sale nor a service charge. `DCGS0076` is a product by its description; map it explicitly instead of relying on the code's shape. Other unfamiliar codes get an explicit `unclassified` status for review. Exclude Amazon fees from net sales (marketplace costs or credits, not merchandise revenue) and report them separately, so the business sees net proceeds after fees; revise if the source's documentation says otherwise, and record the decision. To catch the next unknown code: a maintained code-to-category reference, a test that finds codes missing from it, unknown lines visible in an exception output, the build held until reviewed, and the data or finance owner alerted with code, description, amounts and rows. Correct, and the document/line split is the key insight.
  - Mentor note: "hold the build" conflicts with the Milestone 9 principle. Holding *everything* because of one unknown £48 line blocks every other new sale (the day-3 problem again). Suggested: publish, keep the unknown lines out of net sales as a *named* difference (an exception line in the bridge), mark the run needs attention; **fail** only above a materiality threshold, because then the headline itself is unreliable.
  - Mentor note: the UCI data has thousands of stock codes, so the reference should hold the *exceptions* (service codes, fees, vouchers, odd-shaped products) on top of the standard-shape rule, not every product.
  - Mentor note: the 32 cancelled service lines (POST, M, D…) follow the same logic: a cancelled postage line is a refund of a service charge, not a product cancellation.
- *Is incremental worth it:* at these sizes, switch to a full rebuild. Half a second per refresh doesn't pay for watermarks, lookbacks, backfill tracking and the failure modes they bring, and a rebuild picks up any correction present in landed history (though it can't find a file that never arrived). Incremental wins when full rebuilds threaten the run-time or compute budget (missed deliveries or deadlines, frequent runs, expensive infrastructure), and only if its correction handling fits the data: a 7-day lookback works when late changes arrive within it, or older ones are tracked and backfilled. Measure rebuild and incremental duration as history grows, compute use or cost, run frequency, distance to the reporting deadline, how late corrections arrive, how often backfills are needed, failures and retries, and whether incremental still matches a full rebuild; keep periodic full comparisons as a correctness check. Correct and well balanced; good that "sunk cost" didn't count as a reason to keep it.
  - Mentor note: the pending-backfill notice also had a second job, **making a change to past months visible**. A full rebuild restates history silently: a correction to last December changes December's published figures with no alert (the Milestone 7 discussion about closed periods). Switching to full rebuilds needs a replacement signal: compare each month's totals in the candidate with the published build and raise a notice when a past month changes.
- **Changed as a result** (ADR 0015):
  - Document type and line type are separate. The line type comes from `dim_product`: a reviewed reference of exceptions (`dbt/seeds/stock_code_reference.csv`, each with a reason), else the standard product shape, else `unclassified`. Only product lines on C invoices are cancellations; service lines on them are refunds.
  - Fees, gift vouchers and unclassified codes have their own columns, outside net sales, shown in the headline. Unclassified codes are listed in `unclassified_stock_codes`; they make the run need attention, and fail it above 1% of net sales.
  - The runner rebuilds the current layer in full (`--incremental` stays available). The new `restatement_check` stage notes past months whose totals changed, with before and after.
  - Synthetic results unchanged (£12,574.91). UCI: cancellation rate 12.7% → 2.5%; net sales £840,620.50 → £914,198.42 (fees, vouchers and `S` moved out); `S` (SAMPLES) flagged as unclassified; December flagged as restated. The restatement check caught a change caused by a *rule*, not by data.
  - Found while building it: reconciliation and `sql/04` compute net sales by hand to cross-check the macro, and both missed the new discount term; a test with a discount line made "marts = fact" fail. A duplicated definition is a second place to update.

## After Milestone 10: the full UCI dataset (2026-12-01)

**What we saw** (ADR 0016)

- All 541,909 rows (1 Dec 2010 – 9 Dec 2011) in 27.6 s: staging 16.5 s, dbt 7.6 s; 0 rejected; every reconciliation check passing; peak memory 2.1 GB (Python staging holds the whole file).
- **Independent check:** all lines together = £9,747,747.93, the widely published quantity × price total for this dataset, to the penny.
- `M` (Manual) was mostly credits, not charges (244 refunds, −£146,784, including one −£38,970 credit), making June's "service charges" negative.
- Two giant orders were cancelled within minutes (£77,183.60 on 18 Jan, £168,469.60 on 9 Dec), pushing December's cancellation rate to 28.3%: the synthetic scenario S16, met in real data.
- 14 unclassified codes (gift-shop `DCGS…` items and `S` SAMPLES), −£2,721.99, below the 1% limit.
- Two small bugs of mine: missing descriptions printed as "None", and a complete download named "first1000000".

**Changed as a result** (the learner asked for the suggested changes)

- `M` and `S` → a `manual` line type: inside net sales, with their own column and headline line; service charges are now postage and carriage only (June positive again).
- **Reversed orders:** a sale and its exact mirror-image cancellation (same customer, code, quantity, price) within 60 minutes are flagged. They stay in every figure; a second cancellation rate leaves them out. Full UCI: 424 pairs, £278,406.57; cancellation rate 4.7% → 2.0% without them (December 28.3% → 1.2%).
- `DCGS` (prefix) → product. No unclassified codes remain.
- Net sales is now defined once for Python (`NET_SALES_COLUMNS`), with a test that the dbt macro and `sql/04` match it: the copies had been missed twice.
- The restatement check flagged all 12 past months on the first run after the change, a rule change made visible.
- Synthetic results unchanged (£12,574.91).

## Chunked staging (2026-12-01)

**Decision** (ADR 0017): staging validates a file in chunks (default 50,000 records, `stage --chunk-rows N`) and loads each chunk into DuckDB, keeping only running totals in Python. The month split and Parquet writing happen once at the end. The one piece of state carried across chunks is the `line_key` counter, because a key's number counts earlier matching records anywhere in the file.

**What we saw**

- Full UCI file: staging peak memory 1,247 MB → **641 MB** (50,000-row chunks) or 539 MB (10,000); time 17.4 s → 16.0 s.
- **Output byte-identical** to before: all 14 Parquet files have the same SHA-256. A test requires identical files for chunk sizes 1, 7 and 50,000; size 1 splits invoice 900002's three repeated lines across chunks, so their keys (…|1, …|2, …|3) prove the counter carries over.
- What still grows with file size: DuckDB's copy of the rows (capped by its memory limit; it spills to disk) and the line-key counter.
- A small trap avoided: Python held a reference to the first chunk for the whole loop, so one extra chunk would have stayed in memory.

## Retracting a raw ingestion (2026-12-01)

**Decision** (ADR 0018): `retract <ingestion_id> --reason "..."` appends a retraction line to the manifest; nothing is deleted. `Manifest.records()` reports the ingestion as `retracted`, so every reader that uses only accepted files skips it with no change of its own; dbt's customer-feed model excludes it too. The file's staging parts are removed, and the next run rebuilds without it. Identical bytes delivered again stay out.

**What we saw**

- A retracted delivery: net sales returned exactly to their value before it arrived; the restatement check named October; the report listed the retraction and its reason; `verify-raw` still verified the bytes.
- The mixed synthetic/real load from runbook A8 now recovers with one command, and that recovery is a test.
- Incremental mode needed one change: a processed file that disappears forces a full rebuild, since its rows could be in any month.
- **dbt-duckdb gotcha:** `external_location` is run through Python's `str.format`, so a DuckDB struct literal `{ingestion_id: 'VARCHAR', ...}` raised `KeyError: 'ingestion_id'`. `struct_pack(ingestion_id := 'VARCHAR', ...)` says the same without braces.
