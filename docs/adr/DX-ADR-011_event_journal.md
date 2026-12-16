# DX-ADR-011: The Analytics Event Journal

## Metadata

- **Created By:** Federico Stagni, Dhiraj Kalita
- **Date:** 2026-12-16
- **Status:** Draft
- **Decision Maker(s):** TBD — DiracX schema/OLTP owners, DX-ADR-009 authors
- **Depends on:** [DX-ADR-010](DX-ADR-010_analytics_platform.md) (the analytics platform, whose ingestion contract this construct implements on the OLTP side); sibling of [DX-ADR-009](DX-ADR-009_counters.md) (journalled counters)

## Abstract

Analytics extraction is append-only: a loader reads what is new and moves on. OLTP tables that are **mutated in place** — status flips, terminal transitions, deletions — are therefore invisible to it after their creation row has been read. This ADR defines the **event journal**: a table to which the OLTP appends, **in the same transaction as the state change**, a row per domain event — a per-entity fact, not an aggregate delta — read out by analytics via a monotonic `JournalID` cursor. The construction is the canonical **transactional outbox** pattern (events written locally, relayed by a poller — the standard alternative to log-tailing CDC), with one deliberate deviation: journal rows are **never drained on delivery**; they are kept as an **event ledger** and expire by age, under the same retention discipline as the data they describe.

## Motivation

The platform ADR (DX-ADR-010) commits to pull-based, incremental extraction. For append-only OLTP tables (execution history) that works directly; for mutable ones it silently loses data:

- `RefreshTokens` flips `CREATED → REVOKED` on rotation, theft detection, and logout. The revocation **timestamp** and the rotation **lineage** (which token replaced which) exist nowhere in the OLTP — yet they are exactly what analytics and security operations need (revocation storms are the theft-detection signal; chains are how token lifetime is measured).
- Flow tables (`DeviceFlows`, `AuthorizationFlows`) walk `PENDING → READY → DONE/ERROR` and are then *deleted* by cleanup. Without journals, login-outcome analytics has no outcomes.
- The same shape recurs across the platform: parcel status transitions, transformation states, replica removals. Every domain that mutates will need this.

Three extraction strategies were considered; only journaling survives scrutiny:

1. **Windowed re-extract** (re-read a look-back window to catch mutations): approximate without a mutation timestamp — and with one, it still forces the lakehouse raw layer to *rewrite rows*. Raw is append-only by design; upsert semantics in Parquet are exactly the complexity the platform exists to avoid. Rejected.
1. **Snapshot loads** (periodic level measurements): lose event grain entirely — revocation timing, chains, and flow outcomes vanish. Rejected as a general strategy (remains legitimate for genuine level sources).
1. **Journaling** (adopted): the OLTP appends transition events transactionally; journals are immutable, so extraction is extract-once; raw stays append-only; *deleted* OLTP rows are already captured by their terminal journal entry.

Journaling also pays the OLTP back: the ledger supplies, as a by-product, information the OLTP deliberately did not store (revocation timestamps, lineage) — the OLAP requirements improve the OLTP schema, which is the point of drawing the boundary here.

## Specification

### The journal table

One journal per journaled table (or per coherent table family). Illustrative shape for the first instance (DiracXAuthDB), as specified in the work plan's annex:

```sql
CREATE TABLE `RefreshTokenJournal` (
    `JournalID`      BIGINT       NOT NULL AUTO_INCREMENT,
    `EventType`      ENUM('created','revoked','revoked_all') NOT NULL,
    `JTI`            CHAR(32)     NOT NULL,          -- the entity the event is about
    `Sub`            VARCHAR(256) NOT NULL,          -- key columns carried for read locality
    `ReplacementJTI` CHAR(32)     NULL,              -- payload: set when 'revoked' is a rotation
    `Reason`         VARCHAR(64)  NULL,              -- payload: e.g. 'reuse_detection'
    `InsertedAt`     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),  -- DB clock, skew-proof
    PRIMARY KEY (`JournalID`)
);
```

### The discipline

- **Append in the same transaction** as the state change: no phantom events on rollback, no missing events on commit. This is the transactional-outbox contract and the non-negotiable core.
- **`JournalID` is the cursor**: monotonic auto-increment; the analytics loader extracts `WHERE JournalID > cursor` and nothing else. `JournalID` is simultaneously the **natural key** (DX-ADR-010) of the events — dedup on re-extraction is trivial by construction.
- **Rows are per-entity facts**: the event type, the entity key, the transition-relevant payload. No aggregate deltas.
- **Rows are never drained.** A canonical outbox deletes what its relay delivered; this ledger does not — it expires **by age only**, under the same monthly-partition retention discipline as `RefreshTokens` itself, guarded by a loader-lag assertion in the cleanup job (the retention race must be asserted, not assumed). The cursor tracks delivery; retention decides death.

### Why not the DX-ADR-009 counter journal

The event journal is a sibling of the journalled-counter construct, not an instance of it — and the counter journal specifically cannot serve as the analytics CDC source:

|             | ADR-009 counter journal                           | event journal (this ADR)                      |
| ----------- | ------------------------------------------------- | --------------------------------------------- |
| Row content | key + signed aggregate deltas                     | per-entity facts with payload                 |
| Rows are    | working buffer                                    | permanent record                              |
| Rows die by | the fold task, once aggregated                    | analytics-age retention, if at all            |
| Consumer    | the aggregator, then OLTP reads ("how many now?") | the lakehouse loader ("what happened, when?") |

The fold deletes the counter journal's rows precisely when the loader is not looking, and its deltas have already aggregated away the row identity every analytics question needs. The inheritance runs one way: a counter could be folded *from* an event journal; an event journal can never be reconstructed from a counter journal. What the two constructs share is the append discipline, the DB-clock timestamps, the lock/cursor machinery — which is why the generic shape belongs in `diracx-db` beside the counters (see Open Issues).

### First instance: DiracXAuthDB

- `RefreshTokens`: `created`, `revoked` (with `ReplacementJTI` on rotation — lineage for free), `revoked_all` (with `Reason`, e.g. theft detection). Transitions hooked in `diracx-logic`'s token flows.
- `AuthorizationFlows` / `DeviceFlows`: status transitions (`ready`, `done`, `error`) with client and subject; `created` events are unnecessary because the table mirror captures rows well before cleanup deletes them (unlike `RefreshTokens`, which partition-drops after retention — its event stream must therefore be self-contained).

The workload domain journals its parcel/job transitions with the same construct when it is implemented (DX-ADR-010 lists the sources); until then, its analytics rides on append-only execution-history tables.

## Rationale

- **OLTP-side construct, analytics-side benefit:** capture happens where truth and transaction live; the lakehouse merely reads. This is what makes extraction extract-once and the raw layer append-only.
- **Ledger, not drained outbox:** draining buys nothing here — the event journal has no OLTP readers to slow down (unlike ADR-009, whose reads sum counters *plus* journal and must keep the journal small), while retention buys replay, loader-completeness auditing, and second consumers (security forensics against the operational DB itself).
- **Name the pattern, name the deviation:** reviewers can evaluate "transactional outbox with a polling relay, rows retained as an event ledger" without re-deriving it; the deviation from the textbook is retention policy, not the delivery contract.

## Rejected Ideas

- **Counter journal as CDC source** — fold deletion + delta shape (see the table above).
- **Drained outbox semantics** — deletes the replay, audit, and second-consumer properties for no read-performance gain.
- **Log-tailing CDC** (binlog/redo parsing) — rejected at platform level in DX-ADR-010; re-rejected here at construct level: coupling to OLTP technology for freshness nobody needs.
- **Windowed re-extract** — forces lakehouse upserts and remains approximate.
- **Triggers** — logic in the database, invisible to the application's transaction semantics, unmigratable, and DBA-hostile at WLCG sites.

## Open Issues

- **Generic shape in `diracx-db`:** a general row-journal construct (sharing the ADR-009 cursor/lock machinery, with the counter journal as a specializing fold over it) vs counters-with-row-keys. To be settled with the ADR-009 owners; the AuthDB instance can be hand-rolled first and generalized when the workload domain needs it.
- **Payload convention:** typed columns per event type vs a JSON payload column; `ReplacementJTI` argues for typed where queries filter on it.
- **Retention windows:** journal rows retained exactly as long as the mirrored table, or longer while the lakehouse depends on them as the load path (loader lag bound)?
- **Which domains journal next** (parcels/jobs first after auth, then transformations, replicas?) — driven by the domain ADRs.
- **Relationship to the event stream** (DX-ADR-010): stream producers would read journals — journals are then the single capture point and the stream the fan-out mechanism; to be specified when the stream is designed.
