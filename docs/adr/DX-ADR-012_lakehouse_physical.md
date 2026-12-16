# DX-ADR-012: The Physical Lakehouse — DuckLake over Parquet on S3

## Metadata

- **Created By:** Federico Stagni, Dhiraj Kalita
- **Date:** 2026-12-16
- **Status:** Draft
- **Decision Maker(s):** TBD — DiracX development team
- **Depends on:** [DX-ADR-010](DX-ADR-010_analytics_platform.md) (defines what the lakehouse must be: append-only raw, prunable buckets, in-process attach, multi-table ACID for atomic loader cursors); works with [DX-ADR-011](DX-ADR-011_event_journal.md) (the OLTP-side source of events it extracts)

## Abstract

The physical realization of the DX-ADR-010 lakehouse: a **DuckLake catalog** (transactional metadata in PostgreSQL — recommended — or MySQL) over **Parquet data files on S3-compatible object storage**, read and written by **DuckDB attaching in-process** — no analytics server, ever. This ADR decides the concrete stack, specifies the **load transaction protocol** that operationalizes DX-ADR-010's ingestion contract (raw append with natural-key dedup, bucket maintenance, and cursor advance in **one** DuckLake commit), the bucketing and retention mechanics, and the power-user access path.

## Motivation

DX-ADR-010 fixes the lakehouse's role and a set of hard properties. Translating them into components:

- **Multi-table ACID commit** — the loader's data+cursor atomicity, and the exactly-once ingestion contract, rest on a single transaction spanning raw tables, bucket tables, and the cursor table. This rules out plain Parquet directories and any store without multi-table transactions.
- **In-process engine** — "zero new services" (default deployment) and power-user direct access both require that every writer and reader runs the engine itself; each reader (API request, laptop) brings its own compute.
- **Open formats** — power users, `diracx-mcp`, and future external tooling must be able to read the data without DiracX: open Parquet with a catalog definition that is itself just SQL.
- **Raw forever, buckets as cache** — the physical layout must make bulk append cheap, whole-bucket rewrites droppable, and compaction possible, because raw grows without bound and buckets are disposable.
- **Existing infrastructure only** — the catalog is SQL (the installation already runs one), the data lives in S3 (already required by sandbox/job stores).

## Specification

### Layout

- **Catalog:** DuckLake metadata in **PostgreSQL** (recommended); MySQL support level is an open issue. The catalog is a schema in the installation's existing SQL service — no new stateful component.
- **Data:** **Parquet files on S3-compatible object storage**, laid out per table with time-based partitioning for the large raw sources; a POSIX filesystem is supported for development but not advised in production.
- **Engine:** **DuckDB**, attached in-process by every actor: loader tasks, bucketing task, `/api/analytics` requests, power-user clients. DuckDB is not a server; there is nothing to colocate with.

### The load transaction

One loader round is one DuckLake transaction, and it is the mechanism behind DX-ADR-010's exactly-once ingestion contract:

1. read cursor (`JournalID` from an event journal — DX-ADR-011 — or the source's incremental key);
1. extract the new rows and reconstruct domain events;
1. `INSERT INTO <raw> SELECT ... FROM new_rows WHERE natural_key NOT IN (SELECT natural_key FROM <raw>)` — the **natural-key anti-join** is the dedup that makes re-extraction harmless (this is the load mechanics DX-ADR-010 delegates here);
1. update the affected **bucket** aggregates (delete-and-regenerate the touched time range — buckets are caches, cheap to recompute);
1. upsert the **cursor table**;
1. `COMMIT` — DuckLake's multi-table ACID makes steps 3–5 atomic: cursor and data advance together, or not at all. A crash before commit means the next round re-extracts the same rows and the anti-join makes that idempotent.

A dedicated **compaction/maintenance task** merges small files (each commit adds files) and enforces bucket retention; immutable-additive-file discipline, manifest-free because DuckLake *is* the manifest — the discipline the LHCbDIRAC `ProductionActivityDumpAgent` hand-rolled, off the shelf.

### Readers

- Each `/api/analytics` request runs its own in-process DuckDB: memory-bounded, concurrency-capped, reading buckets first and falling back to raw for uncovered ranges — the fallback is a physical query pattern, not a special mode.
- **Power users** `ATTACH` the catalog with storage credentials (read-only role; short-lived credentials mintable by the API — minting mechanism is an open issue). Direct access is governed by those credentials, per the DX-ADR-010 ladder.
- Snapshots/time travel (DuckLake versioning) give every query a consistent view without locks, and give incident recovery ("what did the dashboard say last Tuesday").

### Retention

- **Raw:** retained indefinitely (DX-ADR-010); growth is a capacity plan, not a policy.
- **Buckets:** prunable caches; the maintenance task enforces the retention window. Sizes and windows (hour/day granularity depth, months of buckets) are open issues — the ADR fixes only that they must nest (daily ⊂ weekly ⊂ monthly) and always be rebuildable from raw.

## Rationale

- **DuckLake, not a bare Parquet lake:** the ACID multi-table commit is non-negotiable for cursor atomicity, and DuckLake provides it with no new service — the catalog is the SQL already there.
- **DuckDB, not a server engine:** every deployment-mode argument of DX-ADR-010 (zero new services default; reader-brings-compute; laptop access) follows from in-process; each API request carrying its own compute also bounds noisy-neighbor effects without a query queue.
- **Parquet:** the lingua franca — every tool in the ecosystem reads it, which is what makes "outside DiracX" access real rather than rhetorical.
- **"Multiplayer" concurrency:** DuckLake's snapshot isolation across concurrent attachers (loaders committing while API readers read) is exactly the model vanilla DuckDB files lack.

## Rejected Ideas

- **ClickHouse:** a strong engine, but a server to deploy, operate, and replicate — against the zero-new-services default, for properties DuckLake already provides here.
- **Iceberg / Delta Lake:** equally governed table formats, but their production toolchains (catalog servers, JVM components) add services to reach the ACID + open-format properties DuckLake delivers with the SQL the installation already runs. Revisit if ecosystem alignment (e.g. a community's existing lakehouse tooling) makes the trade worth it.
- **Postgres/Timescale as the analytics store:** a warehouse re-in-a-box; abandons open files, reader-brings-compute, and S3 economics, and re-creates the legacy AccountingDB pattern this platform replaces.
- **Bare Parquet + manifest files (hand-rolled lakehouse):** the LHCbDIRAC `ProductionActivityDumpAgent` proof-of-concept shows it works — and that you end up re-implementing transactions, compaction, and time travel by hand.

## Open Issues

- Bucket sizes and retention windows (hourly/daily depth) — open to community feedback (moved from DX-ADR-010).
- MySQL catalog support for DuckLake (vs PostgreSQL-only requirement).
- File-size and row-group targets for the large raw sources; compaction cadence.
- Reader concurrency ceiling: benchmark in-process DuckDB per API request under target load; define the cap and queueing behaviour.
- Short-lived credential minting for power-user access (mechanism, UX, audit).
- Per-VO physical layout (separate tables/paths vs shared with `vo` column) — privacy and performance trade-off.
- Schema-evolution governance for raw tables (new dimensions, new event types) and its effect on existing buckets.
