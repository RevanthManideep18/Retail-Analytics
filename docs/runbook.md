# Runbook: when a run alerts

For whoever is on call for the pipeline. Each section: what you see, how to confirm it, how to fix it, how to check it's fixed. Sections D1–D8 are rehearsed by `python -m retail_warehouse drill` in a throwaway copy; the latest results are in [drill_results.md](drill_results.md).

All commands assume `rw() { .venv/bin/python -m retail_warehouse "$@"; }`.

## First five minutes

1. **Exit code** of `rw run` (or the scheduler's alert):
   - `0` succeeded: nothing to do.
   - `3` needs attention: **new data was published**; a notice says what to look at. Not urgent, but don't ignore it.
   - `1` failed: **nothing was published**; readers still see the last good build. Find out why before the next delivery.
2. `rw runs`: is this the first failure, or has it failed for a while?
3. `rw run-status`: which stage failed, its error, retries, and the notices.
4. Logs for that run: `data/runs/<run_id>/run.json` and, for dbt, `data/runs/<run_id>/dbt.log`.
5. Before changing anything: **don't delete raw files or the manifest.** Every other layer can be rebuilt from them; they can't be rebuilt from anything.

| What `run-status` shows | Section |
|---|---|
| `ingest`: `duplicate_ingestion` | [D1](#d1) |
| notice: `... was rejected_schema` | [D2](#d2) |
| rejected lines with `invoice_after_file_received` | [D3](#d3) |
| notice: `took over the lock of ...` | [D4](#d4) |
| `reconcile` failed: `missing from current for no recorded reason` | [D5](#d5) |
| readers get `IO Error`; notice: `published warehouse was unreadable` | [D6](#d6) |
| `dbt_build` failed | [D7](#d7) |
| a published change broke a consumer | [D8](#d8) |
| notice: `pending backfill: ...` (only with `run --incremental`) | [A1](#a1) |
| notice: `unresolved corrections: ...` | [A2](#a2) |
| `Not started: run ... is still running` | [A3](#a3) |
| `gave up after 3 attempts` | [A4](#a4) |
| `schema_check` failed: `breaking change to public mart columns` | [A5](#a5) |
| notice: `past months restated: ...` | [A6](#a6) |
| notice: `unclassified stock codes: ...`, or `reconcile` failed: `unclassified lines within materiality` | [A7](#a7) |
| `reconcile` failed: `synthetic (...) and real (...) sales are mixed` | [A8](#a8) |
| a file stays in the inbox; `ingest` shows `still_arriving=1` | [A9](#a9) |
| a file should never have been ingested (wrong source, test data, sent by mistake) | [A10](#a10) |
| notice: `... is identical to retracted ingestion ...` | [A10](#a10) |

---

<a id="d1"></a>
## D1 · Same file delivered twice

- **You see:** run succeeded; `ingest` shows `duplicate_ingestion=1`.
- **Why it's safe:** the raw layer is content-addressed (ADR 0003). Identical bytes are stored and staged once, whatever the file name.
- **Fix:** nothing. If the source sends duplicates often, tell them; it may hide a delivery they meant to send.
- **Not covered:** a re-export with *different bytes* (another timestamp, row order) is a new file. Its invoices supersede the old ones (ADR 0008), so totals don't double, but it's worth asking why.

<a id="d2"></a>
## D2 · Source changed its file layout

- **You see:** exit `3`; notice `<file> was rejected_schema (stored in raw, not used)`; an entry in `data/runs/schema_changes.jsonl` with the header diff.
- **Confirm:** `rw manifest` shows the file as `rejected_schema`.
- **Fix:** ask the source whether the change is a mistake or permanent.
  - Mistake: they re-send in the agreed layout; drop it in the inbox and `rw run`.
  - Permanent: add `contracts/online_retail_raw.v2.json` describing the new layout, plus a mapping in staging, then `rw run`. The rejected file stays in raw and can be re-ingested.
- **Check:** next run succeeded; the delivery's rows are in the report.

<a id="d3"></a>
## D3 · Sale dated in the future

- **You see:** rejected lines with reason `invoice_after_file_received` (`rw inspect-staging`).
- **Why it matters:** without this rule, one mistyped year (2031 for 2011) moved the watermark to 2031 and every later delivery was treated as "late" → pending backfill forever (found by this drill; ADR 0014).
- **Fix:** ask the source to correct the date and re-send the invoice. Nothing to repair here: the watermark didn't move.
- **If an old file staged before this rule (Milestone 10) moved the watermark:** `rw stage --all` (re-applies the rule), then `rw refresh-current --full` (recomputes the watermark from the data), then `rw run`.
- **Not covered:** a wrong date that is still in the past (2011-12-31 for 2011-01-31). That shows up as a pending backfill notice ([A1](#a1)) or an unexpected month in the report.

<a id="d4"></a>
## D4 · Run crashed half-way

- **You see:** exit `3`; notice `took over the lock of <run_id> (pid ...), which had stopped without finishing`.
- **Why it's safe:** every stage writes to temp files and renames (staging, current, publish), and records state last. Re-running redoes the same work and produces the same result. The published warehouse is only replaced by a fully checked candidate.
- **Fix:**
  1. `rw run-status <dead run_id>`: which stage was running? `dbt.log` if it was dbt.
  2. Find the cause: killed by memory pressure? machine restart? (macOS: Console; Linux: `dmesg`).
  3. Delete its leftovers: `data/staging/_tmp/*`, `data/current/_tmp/*`. Old candidates are deleted automatically (the newest 3 failed ones are kept for debugging).
- **Check:** the run that took over published; the next run succeeds without notices.

<a id="d5"></a>
## D5 · Current-layer partition lost

- **Default (full rebuild, ADR 0015):** the next `rw run` rebuilds the current layer from staging, so the lost folder is recreated before dbt reads it. Readers never see the loss.
- **With `rw run --incremental`:** exit `1` at `reconcile`: `N staged row(s) missing from current for no recorded reason` and `current = full rebuild from staging: differs in <month>`. The published warehouse is untouched (the check runs against the candidate).
- **Confirm:** `rw verify-current` lists the month(s); `ls data/current/sales_lines/`.
- **Fix:** `rw run` (or `rw refresh-current --full`, then `rw run --incremental`). The current layer is derived from staging, so rebuilding it is always safe.
- **If staging is damaged too:** `rw stage --all` first (staging is derived from raw).
- **Then:** find out what deleted it; derived data being recreated doesn't explain why it vanished.
- **Check:** `rw reconcile` all PASS; net sales match the last good report.

<a id="d6"></a>
## D6 · Published warehouse corrupted

- **You see:** readers get `IO Error: Could not read enough bytes`; the next run notes `published warehouse was unreadable` (exit `3`).
- **Fix:** the fastest is `rw rollback` if `retail.previous.duckdb` is readable; otherwise `rw run`, which builds a fresh candidate and publishes it (the runner no longer requires the broken file to be readable, and never copies a broken file over the previous build).
- **Then:** check the disk (`df -h`, disk utility). A corrupted file is a symptom; the cause may still be there.
- **Check:** `rw reconcile` passes; a query on `main_marts.mart_sales_monthly` works.

<a id="d7"></a>
## D7 · Code change breaks a model

- **You see:** exit `1` at `dbt_build`; the error names the model; details in `data/runs/<run_id>/dbt.log`.
- **Why nothing broke for readers:** dbt built a candidate; the published warehouse is byte-for-byte unchanged. The failed candidate is kept in `data/warehouse/candidates/` for debugging.
- **Fix:** `git log -p dbt/` for the recent change; fix it or `git revert`; run `rw dbt build --target-path /tmp/check` locally against a copy if unsure, then `rw run`.
- **Check:** next run succeeds; delete the failed candidate.

<a id="d8"></a>
## D8 · Bad publish needs rolling back

- **You see:** a consumer reports a broken dashboard or wrong numbers after a publish. `data/runs/schema_changes.jsonl` and the run's notices show what changed.
- **Fix now:** `rw rollback`. It puts `retail.previous.duckdb` back with one atomic rename (taking the run lock, so it can't race a run) and keeps the replaced build as `retail.rolled_back.duckdb`.
- **Fix properly:** revert or fix the change. The **next `rw run` publishes a fresh build again**, so pause the schedule if the fix will take time.
- **Note:** after a rollback, `rw report` warns that the warehouse is behind the current layer. That's true and expected until the next good run.
- **Check:** the consumer works; then the fixed run succeeds.

---

<a id="a1"></a>
## A1 · Pending backfill (incremental mode only)

- Since ADR 0015 the runner rebuilds the current layer in full, so this only happens with `rw run --incremental`.
- **You see:** exit `3`; notice `pending backfill: 2010-12, 2011-01`. Newer data **was** published; those months still show their old figures.
- **Fix:** `rw verify-current` to see the differences, then `rw refresh-current --backfill-from 2010-12 --backfill-to 2011-01` and `rw run`. Tell report owners which published months change (see the Milestone 7 review on restating closed periods).

<a id="a2"></a>
## A2 · Unresolved corrections

- **You see:** exit `3`; notice `unresolved corrections: <invoice>`. A newer version of the invoice had a rejected line, so the last valid version stays published.
- **Fix:** `rw inspect-staging` for the reject reason; ask the source for a valid re-send. It clears itself when one arrives.

<a id="a3"></a>
## A3 · Another run is still running

- **You see:** `Not started: run <id> (pid N) is still running`, exit `1`.
- **Fix:** check it's really running (`ps -p N`) and how long (`rw run-status <id>`). A normal run takes seconds; if it's stuck, stop it (`kill N`). The next run takes over the lock ([D4](#d4)). Never delete `data/runs/.lock` while its process is alive.

<a id="a4"></a>
## A4 · Transient retries exhausted

- **You see:** `gave up after 3 attempts: ...` (usually a database lock).
- **Fix:** find who holds the file: `lsof data/warehouse/*.duckdb`. A long-running query on the candidate or a stuck process; end it and `rw run`. If it happens regularly, raise `--max-attempts` or move the schedule.

<a id="a5"></a>
## A5 · Breaking schema change blocked

- **You see:** exit `1` at `schema_check`: `breaking change to public mart columns: main_marts....`.
- **Fix:** agree the change with the people who query those columns. When they're ready, `rw run --allow-schema-change` (the run then needs attention and logs the change). If it wasn't intended, revert the model.

<a id="a6"></a>
## A6 · Past months restated

- **You see:** exit `3`; notice `past months restated: 2010-12 net sales £X → £Y`. The new build **was** published, and it changes figures for months people may already have reported.
- **Why:** a late correction or late sale for an old month (data), or a classification or definition change (rules). Details per month: `data/runs/restatements.jsonl`.
- **Fix:** nothing to repair if the change is right. **Tell the report owners** which months changed, by how much, and why. If finance keeps closed periods closed, agree whether the change is restated or posted as an adjustment in the current period (Milestone 7 review).
- **If the change is wrong:** `rw rollback` ([D8](#d8)), then find the file or rule that caused it.

<a id="a7"></a>
## A7 · Unclassified stock codes

- **You see:** exit `3`; notice `unclassified stock codes: S (2 line(s), £-64.95, ...)`. Or exit `1` at `reconcile`: `unclassified lines within materiality` when their total is above 1% of net sales (nothing published).
- **Why it's not in net sales:** a code that is neither a standard product code nor in the reference is never guessed. It's kept out of net sales and listed in `main_warehouse.unclassified_stock_codes` (description, lines, amount, first and last seen).
- **Fix:** decide what the code is, with the data or finance owner, and add one row to `dbt/seeds/stock_code_reference.csv`: code, `exact` or `prefix`, line type, **reason**. Commit it (the decision is reviewed in git), then `rw run`.
- **Check:** the notice is gone; the code appears in the report's non-product list with its line type. Expect a restatement notice ([A6](#a6)) for past months that contained it.

<a id="a8"></a>
## A8 · Synthetic and real sales mixed

- **You see:** exit `1` at `reconcile`: `synthetic (online_retail_synthetic) and real (uci_online_retail) sales are mixed`. Nothing was published.
- **Why it blocks although every total reconciles:** invented rows added to real ones make every figure meaningless. Reconciling numbers don't prove an output is safe to publish (Milestone 9 review).
- **Fix:** take the stray file out, then put it where it belongs.
  1. `rw manifest --ids` to find its ingestion ID.
  2. `rw retract <ingestion_id> --reason "real data in the synthetic folder"` (the bytes stay in raw; see [A10](#a10)).
  3. `rw run`.
  4. Real data belongs in its own folders (`fetch-uci` writes to `data/uci/inbox`; run with the `data/uci/...` roots from the README).
- **Check:** the run succeeds; the report's banner names one kind of source.

<a id="a9"></a>
## A9 · A file waits in the inbox

- **You see:** the file is still in `data/inbox/<source>/`; `ingest` shows `still_arriving=1`.
- **Why:** it changed less than `--settle-seconds` (60) ago, so it may still be copying. A file cut off mid-copy can contain a row cut inside a number (`12` read as `1`): valid but wrong.
- **Fix:** nothing; the next run takes it. Writers should copy to a temporary name (anything not ending in `.csv`, e.g. `file.csv.tmp`) and rename when done; only `*.csv` is read, and files starting with `.` are ignored.

<a id="a10"></a>
## A10 · Retract an ingestion

- **When:** a file was ingested that should never be used: the wrong source, test data, a file sent by mistake, or one the source withdraws. Not for *corrections*: a corrected file supersedes the old invoices by itself (ADR 0008).
- **Do:**
  1. `rw manifest --ids` to find the ingestion ID.
  2. `rw retract <ingestion_id> --reason "<why>"`. It takes the run lock, appends a retraction to the manifest, and removes the file's staging parts.
  3. `rw run`. It rebuilds the current layer and the warehouse without the file. Expect a restatement notice ([A6](#a6)) naming the past months that change; tell the report owners.
- **What stays:** the raw bytes (still verified by `rw verify-raw`) and the original manifest line. `rw manifest` shows the ingestion as `retracted` with its reason, and the report lists it under data quality.
- **It sticks:** identical bytes delivered again are a duplicate of the retracted ingestion and stay out (the run notes it). To use the data after all, the source sends a corrected file (different bytes). There is no un-retract command.
