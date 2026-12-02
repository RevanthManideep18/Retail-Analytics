# Glossary

Terms are added when a milestone first uses them.

| Term | Meaning | First used |
|---|---|---|
| **Raw layer** | Files exactly as received, never edited. The evidence everything else is built from. | M1 |
| **Hash (SHA-256)** | A 64-character fingerprint of a file's bytes. The same bytes always give the same hash; any change gives a different one. | M1 |
| **Content-addressed storage** | Naming stored files by their hash, so identical content always lands in the same place. | M1 |
| **Manifest** | An append-only log with one entry per ingestion attempt: what arrived, when, from where, and what happened to it. | M1 |
| **Append-only** | New entries are added at the end; earlier entries are never changed or deleted. | M1 |
| **Ingestion** | Bringing a source file into the platform. Here: hash, check the header, copy, record. | M1 |
| **Repeated ingestion** | The same file (same bytes) arriving again. Recorded, but not stored or counted twice. | M1 |
| **Genuine repeated line** | Two identical rows *inside one file* that are both real (for example, a product scanned twice). Not a duplicate to remove. | M1 |
| **Contract** | A written agreement about a dataset's shape. The raw contract fixes column names and order. | M1 |
| **Schema version** | Which contract version a file matched. A file matching none is `rejected_schema`. | M1 |
| **Schema drift** | A source changing its layout (renamed, added, dropped or reordered columns). | M1 |
| **Synthetic data** | Invented data with a realistic shape, used so tests are offline and repeatable. Always labeled. | M1 |
| **Deterministic** | Same inputs, same output, every time. The fixture uses a fixed seed and no clock. | M1 |
| **Fixture** | A small, fixed input file used by tests and demos. | M1 |
| **Atomic write** | Writing to a temp file, then renaming it, so readers see either no file or the complete file. | M1 |
| **Hive-style partitioning** | Folder names like `invoice_month=2010-12/`. Many tools read these as an extra column, which is useful when intended and surprising when not. | M1 |
| **Lockfile** | A list of every installed package at an exact version (here, with hashes), so the environment can be rebuilt identically. | M1 |
| **ADR** | Architecture Decision Record: a short note of a decision, its context and its consequences. | M1 |
| **Decimal vs float** | A float stores binary approximations (`0.1 + 0.2 ≠ 0.3`); a decimal stores exact base-10 digits. Money uses decimal. | M1 (preview) |
| **Staging** | The layer that turns raw text into typed, validated rows. Every row is accepted or rejected with reasons. | M2 |
| **Grain** | What exactly one row of a table represents. Staging grain: one row per data record of one accepted raw file. | M2 |
| **Source-row ID** | Identifies one physical row: file hash + CSV record number. Same on replay; different for identical lines. | M2 |
| **Line key (business key)** | Identifies the real-world line across files: invoice + stock code + occurrence number. Survives a corrected re-send. | M2 |
| **Occurrence number** | Counts repeats of the same invoice + stock code within a file (1, 2, 3…), making identical lines distinguishable. | M2 |
| **Reject reason** | A code saying why a row can't be trusted (for example `invalid_quantity`). Rejected rows keep their original text. | M2 |
| **Quality flag** | A code marking a valid but notable row (for example `zero_price`). Flagged rows are accepted. | M2 |
| **Normalization** | Making equivalent values identical (trimming spaces, upper-casing codes), always flagged so it's traceable. | M2 |
| **Naive timestamp** | A date and time with no time zone. Its meaning is an assumption until documented. | M2 |
| **Wall-clock (local) time** | Time as shown on a local clock, which jumps at daylight-saving changes. | M2 |
| **DST gap / overlap** | Spring: a local hour that never happens. Autumn: a local hour that happens twice. | M2 |
| **fold** | Python's way to choose between the two meanings of a repeated local time (0 = earlier, 1 = later). | M2 |
| **Business date** | The local calendar date a sale belongs to, used for daily reporting. | M2 |
| **Idempotent** | Running an operation again gives the same result. Re-staging the same file gives byte-identical output. | M2 |
| **Parquet** | A columnar file format that stores types (for example DECIMAL(18,3)) and statistics inside the file. | M3 |
| **Columnar storage** | Storing each column's values together, so a query reads only the columns it needs. | M3 |
| **Partition** | One folder of a table, holding rows that share a key value (here: `invoice_month=2010-12`). | M3 |
| **Partition pruning** | Skipping folders that can't match a filter. Seen as "Total Files Read: 1" in `EXPLAIN ANALYZE`. | M3 |
| **Small files problem** | Many tiny files cost more in metadata and opening time than the data itself. A reason to partition by month, not day. | M3 |
| **Atomic rename** | `os.replace` swaps a finished temp file into place in one step; readers never see a half-written file. | M3 |
| **Typed hand-off** | Passing rows between tools in a format whose types are declared, not guessed (JSON Lines + explicit `read_json` columns). | M3 |
| **Peak RSS** | The most physical memory a process used. Logged as a measurement, not a limit. | M3 |
| **Full rebuild** | Recomputing a whole table from its inputs. Simple and always correct, but cost grows with history. | M4 |
| **Incremental load** | Processing only what changed since the last run. Cheaper, but needs state and can miss changes. | M4 |
| **Watermark** | The point up to which data has been processed (here: the latest invoice date published). Stored between runs. | M4 |
| **Lookback window** | Re-processing a margin before the watermark (here 7 days, rounded to the month) to catch slightly late rows. | M4 |
| **Late-arriving data** | Rows that arrive after newer rows were already processed. Inside the lookback they're caught; outside it they're missed by a plain watermark. | M4 |
| **Supersede** | A newer version replacing an older one. Here the newest file that mentions an invoice replaces all its earlier lines. | M4 |
| **Tombstone** | A record that says "this was deleted". The source has none, so a whole invoice can't be deleted. | M4 |
| **Unresolved correction** | A newer version of an invoice that has a rejected line. The last valid version stays published and the invoice is reported until a valid version arrives. | M4 |
| **Backfill** | Deliberately reprocessing a past range. Here it's *bounded*: an explicit month range of at most 24 months. | M4 |
| **Pending backfill** | Months that new files changed but the incremental window didn't cover. Remembered and reported until a backfill fixes them. | M4 |
| **At-least-once + idempotent** | Work may run twice after a crash, but running twice gives the same result, so the effect is exactly once. | M4 |
| **dbt** | A tool that builds tables and views from SQL `SELECT` files, works out their order, and tests the results. | M5 |
| **Model** | One `.sql` file in dbt; it becomes a view or table. | M5 |
| **Source** | Data dbt reads but doesn't build (here: our Parquet files). Referenced with `source()`. | M5 |
| **`ref()`** | How one model refers to another. dbt builds the dependency graph (DAG) from these. | M5 |
| **DAG** | Directed acyclic graph: the order models and tests must run in. A failure skips everything downstream. | M5 |
| **Materialization** | How a model is stored: `view` (a saved query) or `table` (stored rows). | M5 |
| **Model contract** | Declared column names and types that dbt enforces at build time. | M5 |
| **Data test** | A query that returns failing rows; zero rows means pass. Runs against real data. | M5 |
| **Generic / singular test** | Generic: reusable with arguments (`unique`, `expression_is_true`). Singular: one specific SQL file. | M5 |
| **Unit test (dbt)** | Checks a model's logic against hand-written input rows, without real data. | M5 |
| **Test severity** | `error` fails the build; `warn` reports but continues. For conditions that are expected but worth watching. | M5 |
| **Reconciliation** | Comparing data with an independent reference (counts, sums, a rebuild). Catches missing or stale data that rule tests can't. Here: a chain from raw to marts where every difference has a name. | M5, M8 |
| **Star schema** | A fact table in the middle, joined to dimension tables around it. | M6 |
| **Fact table** | One row per event (here: an invoice line), holding keys and numeric measures. | M6 |
| **Dimension table** | Descriptive context for facts (dates, products, customers), one row per thing. | M6 |
| **Measure** | A number you add up in reports (quantity, product sales amount). | M6 |
| **Surrogate key** | A key the warehouse makes for a dimension row, instead of the source's ID. Here a hash, so it's stable across rebuilds. | M6 |
| **Natural key** | The source's own identifier (stock code, customer ID). | M6 |
| **Degenerate dimension** | An identifier kept on the fact with no table of its own (`invoice_no`). | M6 |
| **Date spine** | A generated list of every date in a range, so days without events still exist. | M6 |
| **Fan-out** | A join that matches more than one row and silently duplicates facts. | M6 |
| **Gross vs net** | Gross: sales before cancellations. Net: after. December 2010: £72,856 gross product sales, £68,011 cancelled. | M6 |
| **SCD Type 1** | Slowly changing dimension that overwrites old values. History is lost. | M7 |
| **SCD Type 2** | Keeps one row per version of a dimension member, each valid over an interval. History is kept. | M7 |
| **Change feed** | A source that sends events ("from time X, these are the values") instead of full snapshots. | M7 |
| **Validity interval** | `[valid_from, valid_to)`: when a version applies. Half-open, so a boundary instant belongs to exactly one version. | M7 |
| **Point-in-time join** | Joining a fact to the dimension version valid at the fact's timestamp. | M7 |
| **As was / as is** | Reporting by attributes at the time of the event, or by today's attributes. | M7 |
| **Inferred member** | A dimension row created because a fact refers to something the dimension source never sent. | M7 |
| **Unknown member** | One fixed dimension row for facts with no key at all (sales without a customer). | M7 |
| **Early-arriving fact** | A fact dated before its dimension member's first record. Here it joins a "not yet known" version: the customer is kept, the attributes are unknown. | M7 |
| **Out-of-order event** | An event that arrives after events with later timestamps. Rebuilding from full history puts it in place. | M7 |
| **Mart** | A table built to answer one recurring question, with business definitions applied. | M8 |
| **Macro (dbt)** | A reusable piece of SQL. Used here so "net sales" is defined in exactly one place. | M8 |
| **Net sales** | Product sales + service charges (net of refunds) + manual adjustments + discounts + product cancellations. Keeps a sale even if its debt is later written off; fees, gift vouchers and unclassified codes are outside it (ADR 0015). | M8, M10 |
| **Net sales after bad debt** | Net sales + bad-debt write-offs (negative): a named management measure, shown with its bridge. | M8 |
| **Cancellation rate** | Cancelled value ÷ product sales value. NULL when nothing was sold (0/0 isn't 0%). | M8 |
| **Stale build** | Derived tables that weren't rebuilt after their inputs changed. Caught by comparing fact to current. | M8 |
| **Half away from zero / half to even** | Two rounding rules for an exact half: 2.345 → 2.35 or 2.34. Mixing them gave one report two totals. | M8 |
| **Control totals** | Counts and sums sent by a source with its data, so the receiver can prove nothing was lost in transit. | M8 |
| **Runner / orchestration** | Running pipeline stages in order, recording each, and stopping on failure. | M9 |
| **Run ID** | A unique name for one pipeline run, linking its stages, logs and metrics. | M9 |
| **Transient vs permanent error** | Transient: may succeed if retried (a lock, a timeout). Permanent: the same inputs fail the same way (a test). Only transient errors are retried. | M9 |
| **Exponential backoff** | Waiting longer before each retry (1 s, 2 s, 4 s), so a struggling resource gets room to recover. | M9 |
| **Candidate build** | A complete new version built beside the published one, checked before it replaces it. | M9 |
| **Atomic swap (publish)** | Replacing the published file with the candidate in one rename; readers see old or new, never a mixture. | M9 |
| **Breaking vs additive change** | Removing or retyping a column breaks consumers; adding one doesn't. | M9 |
| **Lock file** | A file that says "a run is in progress", created atomically so only one run can hold it. Stale if its process is gone. | M9 |
| **Exit code** | The number a command returns to whoever started it (a scheduler): 0 ok, non-zero needs action. | M1, M9 |
| **Incident drill** | Breaking a copy of the system on purpose to check the break is detected and the documented recovery works. | M10 |
| **Runbook** | Step-by-step instructions for the person on call: symptom → confirm → fix → verify. | M10 |
| **Rollback** | Putting the previous published version back, to buy time while the cause is fixed. | M10 |
| **Explained by subtraction** | Calling whatever is left over by one name. It "explains" everything, including losses, so each difference must be computed on its own terms. | M10 |
| **Benchmark** | Measuring time and memory at several data sizes, to see what grows and what doesn't. | M10 |
| **Fixed cost vs per-row cost** | Time spent regardless of data size (dbt's start-up) vs time that grows with rows (Python staging). | M10 |
| **Lineage** | Which tables (and columns) each table is built from, and who reads it: answers "if this changes, what breaks?" | M10 |
| **Generated documentation** | Docs produced from the code itself, with a test that fails when they're out of date. | M10 |
| **Empty-input case** | What happens when a source has no files or a step has no rows: easy to forget, because test data always has some. | M10 |
| **Attribution** | Naming a dataset's creator and license wherever it's used; required by CC BY. | M10 |
| **Document type vs line type** | What the invoice is (sale, cancellation, adjustment) vs what the line is (product, fee, voucher…). A cancellation document can carry a fee; only product lines on it are product cancellations. | M10 |
| **Reference data (seed)** | A small, reviewed table kept in git and loaded by dbt: here, the exceptions to the standard stock code, each with a reason. | M10 |
| **Unclassified** | A code nobody has decided about yet: kept out of the headline measure and listed for review, never guessed. | M10 |
| **Materiality** | The size above which an error changes a decision. Here: unclassified lines above 1% of net sales fail the run. | M10 |
| **Restatement** | A change to figures already published for a past period. Shown with before and after, not applied silently. | M10 |
| **Settle time** | How long a file must stay unchanged before it's read, so a file still being copied isn't picked up half-written. | M9 review |
| **Write then rename** | Writing to a temporary name and renaming when complete: readers see the whole file or none of it. | M3, M9 review |
| **Ready marker** | A separate empty file the sender writes last, meaning "the data file is complete". | M9 review |
| **Retention rule** | How many old copies (here: failed candidates) to keep before deleting, so debugging leftovers can't fill the disk. | M9 review |
| **Reversed order** | A sale and its exact mirror-image cancellation within an hour: an order undone, not goods returned. Kept in the figures, left out of a second cancellation rate. | ADR 0016 |
| **Manual adjustment** | A line entered by hand (`M`, `S`): charges and credits to the customer. Inside net sales, shown separately. | ADR 0016 |
| **Independent check** | Comparing a result with a figure computed by someone else from the same data (here, the published UCI total). | ADR 0016 |
| **Chunked (streaming) processing** | Reading and processing a file a fixed number of rows at a time, so memory depends on the chunk size, not the file size. | ADR 0017 |
| **Chunk invariance** | The result must be the same whatever the chunk size; tested here by requiring byte-identical output for chunk sizes 1, 7 and 50,000. | ADR 0017 |
| **Retraction** | Taking an ingested file out of use by recording that decision (with a reason), not by deleting it. The bytes stay as evidence; every layer stops using them. | ADR 0018 |
| **Tombstone** | A record that says "this is gone" without erasing what it refers to; a retraction line is one. | ADR 0018 |
