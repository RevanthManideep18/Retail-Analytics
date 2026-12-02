# ADR 0013: One runner: run IDs, retries for transient errors only, build-check-swap publishing

- **Status:** accepted
- **Date:** 2026-12-01

## Context

Until now each step was a separate command run by hand, in the right order. Readers queried the same DuckDB file that dbt was rebuilding, so a failed or half-finished build was what they saw. Nothing recorded what ran, how long it took, or what changed.

## Decision

**1. One command, fixed stages** (`python -m retail_warehouse run`, `runner.py`):

`ingest → stage → refresh_current → dbt_build → reconcile → schema_check → publish → report`

A failed stage skips everything after it. Run status: `succeeded` (exit 0), `needs_attention` (exit 3: published, but someone should act, e.g. pending backfill or a file with an unknown layout), `failed` (exit 1: nothing published).

**2. An inbox.** Files in `data/inbox/<source_name>/*.csv` are ingested, then moved to `_ingested/` (prefixed with their hash), since the raw layer keeps the bytes. Re-dropping a file is still safe: ingestion detects identical bytes.

**3. Run records** in `data/runs/`:

| File | Content |
|---|---|
| `<run_id>/run.json` | every stage: status, attempts, seconds, metrics, error; rewritten after each stage, so a running run is visible |
| `<run_id>/dbt.log`, `dbt_target/` | dbt's output and `run_results.json` |
| `runs.jsonl` | one line per finished run |
| `metrics.jsonl` | one line per stage per run (seconds, attempts, rows, peak memory), for trends |
| `schema_changes.jsonl` | raw files with unknown layouts, and warehouse column changes |

Run IDs are `run_<UTC time>_<4 hex>`. `runs` and `run-status [RUN_ID]` read them.

**4. Retries only for transient errors.** `TransientError`, timeouts and blocked I/O are retried up to `--max-attempts` (3) with exponential backoff (1 s, 2 s, 4 s). Everything else (a failed data test, a contract, a reconciliation) fails at once: the same inputs fail the same way, and retrying only delays the alert. A dbt failure is treated as transient only if its log reports a database lock.

**5. Build, check, then swap.** dbt builds a fresh **candidate** database (`data/warehouse/candidates/<run_id>.duckdb`). Reconciliation and the schema check run against the candidate. Only then is it published with one `os.replace` onto `data/warehouse/retail.duckdb`, after copying the old file to `retail.previous.duckdb` for rollback. A reader opening the warehouse gets the old complete file or the new complete file, never a mixture. A failed run leaves the published file untouched and keeps its candidate for debugging.

**6. dbt runs in a separate process.** In-process, dbt-duckdb keeps its connection open (ADR 0009); a separate process closes it on exit, so the candidate is complete before the swap. The runner also refuses to publish if a `.wal` file is left next to the candidate.

**7. Schema-change check.** Columns of the candidate and the published database are compared (`main_staging`, `main_warehouse`, `main_marts`). Every change is logged. **Added** columns are safe. **Removed or retyped columns in `main_marts`** (the public tables) break whoever queries them, so they block publishing unless `--allow-schema-change` is given; the run then needs attention.

**8. A pending backfill is an explained difference.** Reconciliation's "current = full rebuild" check passes when the only differing months are recorded as pending backfill (ADR 0008); they stay a notice, and the run needs attention. Any other differing month fails the run.
  - *Found by simulating four days of deliveries:* the first version failed the run whenever a backfill was pending, so a late correction to December blocked November's new sales from being published until someone backfilled. Readers were left on an older build that was missing the same correction *and* the new data.

**9. A lock** (`data/runs/.lock`, created with `O_EXCL`, holding the PID) prevents two runs at once. A lock whose process no longer exists is stale and taken over.
  - *Milestone 10 review (ADR 0015):* `refresh_current` now rebuilds in full by default (`--incremental` keeps the watermark), and a new `restatement_check` stage notes any past month whose totals changed.
  - *Milestone 10:* taking over a stale lock is now a notice (needs attention). An unreadable published warehouse no longer blocks publishing, and `rollback` restores the previous build (ADR 0014).

## Revised after review (the learner's Milestone 9 answers)

- **The inbox waits for files to settle.** A file changed in the last `--settle-seconds` (default 60) is left for the next run (`still_arriving` in the ingest metrics); dotfiles are ignored. Writers copy to a temporary name and rename, since only `*.csv` is read. A file cut off mid-copy can hold a row cut inside a number ("12" read as "1"): valid, wrong, and invisible to every check. The strongest defence is still a row count and checksum from the source (Milestone 8 review).
- **Synthetic and real sales mixed block publishing** (a reconciliation check, runbook A8). Every total can reconcile while the figures mean nothing; the report banner alone only warned.
- **Failed candidates are pruned:** the newest 3 are kept for debugging, older ones deleted at the end of every run (`pruned_candidates` in the run record). Unbounded failed candidates could fill the disk, and a full disk fails every run.
- *Later, ADR 0018:* `retract` takes an ingestion out of the pipeline (bytes kept), which replaces rebuilding a data folder after a mixed load.
- *The principle behind "needs attention" vs "failed",* in the learner's words: block when the output is unsafe, invalid or incompatible; publish when the issue is bounded, the output still usable, and the problem clearly flagged. Put relatively: **is the new build worse for a reader than the one already published?**

## Consequences

- Measured 2026-12-01 on the real data: a run takes 4.8 s; `dbt_build` is 4.6 s of it, mostly dbt's startup. Child peak memory ≈ 279 MiB.
- Building a fresh candidate each run also keeps the file compact: 2.6 MB, against 5.3 MB for the file dbt had rebuilt in place many times.
- Staging views in the warehouse still read Parquet at query time, so they aren't a snapshot; the tables (warehouse, marts) are.
- The runner rebuilds the warehouse even when nothing changed. That's simple and always correct at 5 s; skipping unchanged runs would need to track the dbt project's version too.
- Failed candidates accumulate in `candidates/` until removed by hand. A retention rule would be needed for a long-running deployment. *(Added after review: the newest 3 are kept.)*
- Still one machine and one process at a time; a scheduler (cron, or a real orchestrator) would call `run`, and use its exit code to alert.
