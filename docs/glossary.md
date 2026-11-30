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
| **Grain** | What exactly one row of a table represents. | M2+ |
