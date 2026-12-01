# ADR 0011: SCD Type 2 customers from a change feed, rebuilt from full history

- **Status:** accepted
- **Date:** 2026-12-01

## Context

Customers move country and change segment (retail or wholesale). Reports need two different answers: "sales by the segment the customer had **when they bought**" (as was) and "sales by the segment they have **now**" (as is). Overwriting the customer row (SCD Type 1) loses the first. SCD Type 2 keeps one row per version, each with a validity interval.

The source is a synthetic **change feed**: rows saying "from instant X, customer C has country K and segment S". Real feeds are messy: re-sent rows, changes to the same values, events that arrive after later ones, corrections, invalid rows, customers who buy but never appear.

## Decision

**1. The feed is a second raw source.** Contract `customer_changes_raw` v1 (`CustomerID, EffectiveAtUTC, Country, Segment`), source `customer_changes_synthetic`, landed by the unchanged `ingest` command. Python `stage` now handles only `online_retail_raw` files; dbt reads the feed.

**2. dbt reads raw files through the manifest.** `stg_customer_changes` joins the stored CSVs to `raw.manifest` and keeps only `accepted` files: a file rejected for its schema is stored in the same folder. The manifest also gives each file its order of arrival (`file_rank`).

**3. Times are UTC instants with an explicit `Z`.** A naive time such as `2011-01-05 10:00:00` is rejected (`invalid_effective_at`): around a daylight-saving change it can mean two instants, and an interval boundary must be exact. Sales join on `invoice_ts_utc`.

**4. Rebuild the whole history on every run** instead of updating versions incrementally (as dbt snapshots do). At this size it costs milliseconds, and it makes late and corrected events correct by construction:

| Messy input | Rule |
|---|---|
| identical event re-sent | counted once |
| same customer and instant, different values, different files | newest file wins (a correction) |
| same, within **one** file | can't be resolved: `assert_no_conflicting_customer_changes_in_one_file` fails |
| change to the same values | not a new version |
| event earlier than ones already known | slots into its place in the timeline |
| invalid row | kept in staging with `reject_reasons`, ignored by the dimension (warn test) |

**5. Intervals are half-open in UTC:** a version applies when `valid_from <= instant < valid_to`. The next version's `valid_from` equals this one's `valid_to`, so an instant on a boundary belongs to exactly one version.

**6. Covering every sale**

- **Before a customer's first feed record, their attributes are not known.** Each feed customer gets a **"not yet known"** version from 1900 to the first record: the customer ID is kept, country is NULL and segment is `unknown` (`is_not_yet_known`). The first real version starts at its recorded instant. Sales on a not-yet-known version are reported by a `warn` test: in the fixture, 90011's four December invoices (10 lines, £398.60), made before its first record on Jan 1.
  - *Revised the same day* after review. The first version originally reached back to 1900, which assumed the first observed attributes were always true; wrong if the customer changed earlier or the first record was itself wrong. Sending those sales to the single unknown member instead would lose *who* bought, breaking per-customer reports and customer counts. If reliable evidence shows when attributes took effect, the feed should send that instant; it is never inferred from when a record first appeared.
- Customers who buy but never appear in the feed get one **inferred** version (segment `unknown`, warn test). 90012 in the fixture.
- One **unknown member** (`customer_key = 'unknown'`) for sales without a customer ID.
- The last version runs to 9999 and is `is_current`.

**7. Keys:** `customer_key = md5(customer_id | valid_from)[:16]`. A customer has several rows, so `customer_id` alone can't be the key. Using `valid_from` keeps each version's key stable across rebuilds, as long as that version's start instant doesn't change. The not-yet-known version always starts in 1900, so its key never changes.

**8. The fact stores the version valid at sale time** (`customer_key`). "As is" reporting joins `customer_id` to the current version instead.

## Consequences

- **Tests:** versions tile the timeline exactly (no overlaps, no gaps, 1900 to 9999), one current version per customer, `valid_from < valid_to`, `customer_key` unique, the fact's `customer_key` not null and resolving, reconciliation (the history join must not add or drop lines), and a unit test with duplicates, a no-op, a late event, a correction and an inferred customer, and a `warn` test for sales made before the customer is known.
- **Overlap experiment:** making versions overlap by 7 days duplicated 90001's Dec 22 and Dec 25 sales. The overlap test and reconciliation failed; `unique` on `customer_key` still passed.
- **As was vs as is:** 90002's Dec 1 sale (£46.80) is retail as was, wholesale as is.
- **Display gotcha:** `TIMESTAMPTZ` values print in the *session's* time zone. A connection left on the Mac's local zone (US Central) showed `1899-12-31 18:00`. dbt sets `TimeZone = UTC`; ad-hoc queries should too.
- Measured 2026-12-01: 7 models, 68 data tests, 3 unit tests; dbt's work 1.4 s, 3.8 s wall-clock, peak ≈ 251 MiB.
- A full rebuild of the dimension changes old versions when a correction arrives, so an old report can change when re-run. That is the point (it was wrong before), but it should be visible; Milestone 9's publish log will record it.
- At millions of customers, rebuilding history every run gets expensive; incremental SCD2 (dbt snapshots or merge logic) would then be needed, with the late-event handling done by hand.
