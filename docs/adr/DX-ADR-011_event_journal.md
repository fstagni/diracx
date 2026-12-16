# DX-ADR-011: The Analytics Event Journal

## Metadata

- **Created By:** Federico Stagni, Dhiraj Kalita
- **Date:** 2026-12-16
- **Status:** Draft
- **Decision Maker(s):** TBD — DiracX schema/OLTP owners, DX-ADR-009 authors
- **Depends on:** [DX-ADR-010](DX-ADR-010_analytics_platform.md) (the analytics platform, whose ingestion contract this construct implements on the OLTP side); sibling of [DX-ADR-009](DX-ADR-009_counters.md) (journalled counters)

## Abstract

Analytics extraction is append-only: a loader reads what is new and moves on. OLTP tables that are **mutated in place** — status flips, terminal transitions, deletions — are therefore invisible to it after their creation row has been read. This ADR defines the **event journal**: a contract for a table to which the OLTP appends, **in the same transaction as the state change**, a row per domain event — a per-entity fact, not an aggregate delta — read out by analytics via a monotonic journal-ID cursor. The construction is the canonical **transactional outbox** pattern (events written locally, relayed by a poller — the standard alternative to log-tailing CDC), with one deliberate deviation: journal rows are **never drained on delivery**; they are kept as an **event ledger** and expire by age, under the same retention discipline as the data they describe.

The contract is domain-neutral, and so is the need: DiracX OLTP schemas have already produced three hand-rolled variants of the pattern (`TransformationLog`/`WorkgraphLog`, the job `LoggingInfo` history, the RSS status logs) with different shapes and no machine-readable contract. This ADR fixes the shape once — **the primitive** — defines how a domain instantiates it — **the instance pattern** — and declares which existing tables already conform.

**Scope: DiracX-owned OLTP only.** Everything journaled is a `diracx-db` schema written by DiracX code. DIRAC's legacy servers (`JobDB`, `JobLoggingDB`, `PilotAgentsDB`, …) are never journalled or live-read for analytics: their footprint is covered exclusively by DX-ADR-010's historic import. In a coexisting installation the legacy databases simply age; the journals live where DiracX writes.

## Motivation

The platform ADR (DX-ADR-010) commits to pull-based, incremental extraction. For append-only OLTP tables that works directly; for mutable ones it silently loses data:

- `RefreshTokens` flips `CREATED → REVOKED` on rotation, theft detection, and logout. The revocation **timestamp** and the rotation **lineage** (which token replaced which) exist nowhere in the OLTP — yet they are exactly what analytics and security operations need (revocation storms are the theft-detection signal; chains are how token lifetime is measured).
- Pilot lifecycle: the current `PilotAgents` port walks its status machine with no history table at all — the same shape as `RefreshTokens` — and the pilot representation is in any case being redesigned in DiracX: an argument for fixing the journal contract *before* that redesign lands, not for journaling today's table.
- `Parcels` mutates `Status` in place, keeping only `CompletedAt`; per-transition times are lost — and parcel lifecycle is the raw material of the `jobs.*` sources.
- Flow tables (`DeviceFlows`, `AuthorizationFlows`) walk `PENDING → READY → DONE/ERROR` and are then *deleted* by cleanup. Without journals, login-outcome analytics has no outcomes.

Three extraction strategies were considered; only journaling survives scrutiny:

1. **Windowed re-extract** (re-read a look-back window to catch mutations): approximate without a mutation timestamp — and with one, it still forces the lakehouse raw layer to *rewrite rows*. Raw is append-only by design; upsert semantics in Parquet are exactly the complexity the platform exists to avoid. Rejected.
1. **Snapshot loads** (periodic level measurements): lose event grain entirely — revocation timing, chains, and flow outcomes vanish. Rejected as a general strategy (remains legitimate for genuine level sources).
1. **Journaling** (adopted): the OLTP appends transition events transactionally; journals are immutable, so extraction is extract-once; raw stays append-only; *deleted* OLTP rows are already captured by their terminal journal entry.

The case for a *general contract*, rather than per-domain designs, is that the pattern is already converging in the dark: DX-ADR-004 mandates in-transaction state-change logging for transformations, the job history table is append-only per transition, RSS keeps status logs — three domains independently grew the same organ with three shapes. Without a contract the next domain (parcel transitions, pilot transitions) grows a fourth variant, and analytics must special-case each; with a contract each variant is either conformant by construction or a known gap.

Journaling also pays the OLTP back: the ledger supplies, as a by-product, information the OLTP deliberately did not store (revocation timestamps, lineage) — the OLAP requirements improve the OLTP schema, which is the point of drawing the boundary here.

## Specification

### The primitive — invariants (every instance, no exceptions)

1. **Append in the same transaction** as the state change: no phantom events on rollback, no missing events on commit. This is the transactional-outbox contract and the non-negotiable core.
1. **A global monotonic ID is the cursor**: auto-increment primary key; the loader extracts `WHERE id > cursor` and nothing else. The ID is simultaneously the **natural key** (DX-ADR-010) of the events — dedup on re-extraction is trivial by construction. A per-entity sequence (e.g. a `SeqNum` per job) is *not* a cursor: only a global ID removes the need for timestamp-based cursors, which are exposed to clock skew and ties.
1. **Rows are per-entity facts**: the event type, the entity key, the transition-relevant payload. No aggregate deltas.
1. **Timestamped by the DB clock**, never by application time.
1. **Rows are never drained.** A canonical outbox deletes what its relay delivered; this ledger does not — it expires **by age only**, under the same partition-drop retention discipline as the data it describes, guarded by a loader-lag assertion in the cleanup job (the retention race must be asserted, not assumed). The cursor tracks delivery; retention decides death. For the volume classes the workload domains represent (10⁴–10⁶ transitions/day), monthly partitioning is therefore part of the contract, not an optimization.

Superset row shape (instances constrain it):

```sql
CREATE TABLE `<Entity>Journal` (
    `JournalID`  BIGINT       NOT NULL AUTO_INCREMENT,   -- cursor + natural key
    `EventType`  ...          NOT NULL,                  -- constrained vocabulary (below)
    `<KeyCols>`  ...          NOT NULL,                  -- the entity the event is about
    ...                                                   -- typed payload columns + JSON payload
    `InsertedAt` DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (`JournalID`)
) -- partitioned by InsertedAt month (volume classes)
```

### The primitive — degrees of freedom (per instance)

- **Event vocabulary**: a closed `ENUM` where the domain's events are enumerable (auth: `created/revoked/revoked_all`); an open `EventType` string carrying `(OldStatus, NewStatus)` where the domain has a state machine; orthogonal status dimensions (a job's status × minor status × application status) are payload, not a transition enum — one vocabulary per dimension, never a cross-product.
- **Payload**: typed columns for anything analytics filters on (e.g. `ReplacementJTI`, `Site`), a JSON `Data` column for everything else. This is where `TransformationLog` already converged, independently.
- **Retention window**: journal rows age out with their entity class (token partitions vs. pilot history), always under the loader-lag guard.
- **Journal per table, not per entity**: one journal per journaled table (or coherent family). A job's story spans `Jobs`, its logging history, and the pilot mapping; the *transform* joins them across sources (DX-ADR-010). A per-entity "mega-journal" would put cross-table semantics in the OLTP, where they don't belong.

### DiracX implementation

A generic row-journal construct in `diracx-db`, beside the journalled counters of DX-ADR-009 (as implemented): the same append-in-transaction discipline, DB-clock timestamps, and cursor/lock machinery; the counter journal remains a *specializing fold* over row-level facts, not the other way round (see below). Domains may also hand-roll the first instance and generalize when the second lands — but the hand-roll must satisfy the invariants, which is what the how-to doc (the `add-an-analytics-source` walkthrough) will check.

### Why not the DX-ADR-009 counter journal

The event journal is a sibling of the journalled-counter construct, not an instance of it — and the counter journal specifically cannot serve as the analytics CDC source:

|             | ADR-009 counter journal                           | event journal (this ADR)                      |
| ----------- | ------------------------------------------------- | --------------------------------------------- |
| Row content | key + signed aggregate deltas                     | per-entity facts with payload                 |
| Rows are    | working buffer                                    | permanent record                              |
| Rows die by | the fold task, once aggregated                    | analytics-age retention, if at all            |
| Consumer    | the aggregator, then OLTP reads ("how many now?") | the lakehouse loader ("what happened, when?") |

The fold deletes the counter journal's rows precisely when the loader is not looking, and its deltas have already aggregated away the row identity every analytics question needs. The inheritance runs one way: a counter could be folded *from* an event journal; an event journal can never be reconstructed from a counter journal. What the two constructs share is the append discipline, the DB-clock timestamps, the lock/cursor machinery.

### Instance pattern and the declared instances

A domain adopting the primitive specifies: journaled tables, event vocabulary, payload split (typed vs. JSON), retention window. Known instances in DiracX OLTP:

1. **AuthDB (first instance).** `RefreshTokens`: `created`, `revoked` (with `ReplacementJTI` on rotation — lineage for free), `revoked_all` (with `Reason`, e.g. theft detection); hooked in `diracx-logic`'s token flows. `AuthorizationFlows`/`DeviceFlows`: status transitions (`ready`, `done`, `error`) with client and subject; `created` events are unnecessary because the table mirror captures rows well before cleanup deletes them (unlike `RefreshTokens`, which partition-drops after retention — its event stream must therefore be self-contained).
1. **Workload (next).** The workload instance is specified against the *domains*, not against interim table shapes: pilot lifecycle transitions and parcel transitions are mutable-status, no-history subject matter — the `RefreshTokens` pattern — and their journals are what the pilot and `jobs.*` sources will extract. Both underlying representations are in motion (the pilot schema is being redesigned; the TransformationDB extensions are landing now), so the instance specs follow each design as it settles while the *contract* binds it now: journal-first, no ad-hoc transition log beside the primitive, and no journal built against a shape known to be provisional. The job domain otherwise rides on its existing append-only logging history (below), not on new journals.
1. **Convergence — pre-contract siblings.** Existing DiracX tables are declared against the invariants rather than replaced:
    - `TransformationLog` / `WorkgraphLog`: append-in-transaction (DX-ADR-004 mandate), monotonic `LogID`, open `EventType` + `(OldStatus, NewStatus)` + JSON `Data`, never deleted ("survives cleaning") — **conformant by construction**. Analytics adds a loader using `LogID` as the cursor; no schema change beyond retention policy (open issue: they have no age-based expiry at all today).
    - Job `LoggingInfo` (status history keyed `(JobID, SeqNum)`): the canonical append-only source, already the natural workload raw-mirror; its deviation from the primitive is the lack of a *global* monotonic ID, so extraction falls back to its status-time cursor — accepted as a legacy degradation; adding a global ID is an open issue.
    - RSS status logs: same shape, third vocabulary; conformant or grandfathered as RSS analytics demand decides.
    - The rule this sets: **a domain whose existing log already meets the invariants gets a loader, not a migration**; the primitive binds designs that don't exist yet.

## Rationale

- **OLTP-side construct, analytics-side benefit:** capture happens where truth and transaction live; the lakehouse merely reads. This is what makes extraction extract-once and the raw layer append-only.
- **Ledger, not drained outbox:** draining buys nothing here — the event journal has no OLTP readers to slow down (unlike ADR-009, whose reads sum counters *plus* journal and must keep the journal small), while retention buys replay, loader-completeness auditing, and second consumers (security forensics against the operational DB itself).
- **A contract, not a table:** the invariants are few and domain-neutral; what varies (vocabulary, payload, retention) is declared per instance. The three existing hand-rolls validate the invariants — each already obeys the transactional core, and their divergences (timestamp cursors, no expiry, human-oriented payloads) are exactly what the contract prevents going forward.
- **Name the pattern, name the deviation:** reviewers can evaluate "transactional outbox with a polling relay, rows retained as an event ledger" without re-deriving it; the deviation from the textbook is retention policy, not the delivery contract.

## Rejected Ideas

- **Counter journal as CDC source** — fold deletion + delta shape (see the table above).
- **Drained outbox semantics** — deletes the replay, audit, and second-consumer properties for no read-performance gain.
- **Log-tailing CDC** (binlog/redo parsing) — rejected at platform level in DX-ADR-010; re-rejected here at construct level: coupling to OLTP technology for freshness nobody needs.
- **Windowed re-extract** — forces lakehouse upserts and remains approximate.
- **Triggers** — logic in the database, invisible to the application's transaction semantics, unmigratable, and DBA-hostile at WLCG sites.
- **Per-entity mega-journals** (one stream per domain entity, spanning tables) — cross-table transactional semantics in the OLTP; the transform layer already joins per-table journals.
- **Journaling DIRAC legacy databases** — outside DiracX's write path (their code doesn't adopt our transaction discipline); the legacy footprint is DX-ADR-010's historic import, never a live journal.

## Open Issues

- **Generic shape in `diracx-db`:** a general row-journal construct (sharing the ADR-009 cursor/lock machinery, with the counter journal as a specializing fold over it) vs counters-with-row-keys. To be settled with the ADR-009 owners; the AuthDB instance can be hand-rolled first and generalized when the workload domain needs it.
- **Retention for conformant logs:** `TransformationLog`/`WorkgraphLog` have no age-based expiry today — subject them to the partition-drop discipline (with the loader-lag guard) or leave them unbounded?
- **Global ID for legacy histories:** retrofit a global monotonic ID to `LoggingInfo`-style tables, or accept the status-time cursor for them permanently?
- **Payload convention:** typed columns per event type vs a JSON payload column; `ReplacementJTI` argues for typed where queries filter on it (the convention above fixes the rule, not the split for each instance).
- **Which domains journal next** (pilots, parcels, transformations, replicas?) — driven by the domain ADRs; workload first because its representations are being designed now (pilot schema, TransformationDB extensions) — the moment to design journals *in*, not bolt them on after. The pilot journal instance spec waits for the redesigned pilot schema.
- **Relationship to the event stream** (DX-ADR-010): stream producers would read journals — journals are then the single capture point and the stream the fan-out mechanism; to be specified when the stream is designed.
