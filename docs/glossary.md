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
