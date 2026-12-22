# Consolidate Vehicle History Implementation Plan

**Goal:** Retain the user's four commented vehicle tables, remove four redundant auxiliary tables and adapt both backends.

**Architecture:** The partitioned vehicle_status_history is the sole telemetry store. A nullable commented mqtt_data JSONB column retains event and merged state; business_status=false marks observations Java must skip for current business status. Redis is rebuildable. Original columns and partition keys are unchanged.

**Tech Stack:** PostgreSQL/PostGIS, asyncpg, Redis, FastAPI, Spring/MyBatis.

## Constraints

- Preserve original table OIDs, comments, fields, partitions and rows.
- Back up before dropping anything. Migration refuses nonempty auxiliary tables or unexpected dependencies.
- Startup validates schema; it never creates auxiliary tables.
- Preserve HTTP data, source-time filtering, dedup, out-of-order handling and commit-before-ACK.
- Unbound messages retry without ACK and without blocking bound devices; retry queue is bounded.
- Preserve unrelated uncommitted work; no commits or branch changes.

## Steps

- [x] Observe a failing real-PostgreSQL test proving duplicate persistence.
- [x] Add transactional cleanup 003, make 001 validation-only, remove superseded 002.
- [x] Adapt Store and BusinessStatusMapper to history metadata, per-topic locks and dedup; rebuild Redis from history.
- [x] Replace outbox tasks with cache refresh and add bounded unbound-message retries.
- [x] Verify canonical table count, metadata, dedup, late messages, Redis outage/restart, transaction rollback, restricted-role startup and cleanup conflicts in real PostgreSQL tests.
- [x] Filter Java current/trajectory queries; run Java tests and live FastAPI contract checks.
- [x] Update docs and independently review focused changes.
- [x] Back up actual DB, execute cleanup, verify original objects/data and four top-level tables; save results.

## Verification result

Python: 196 passed. Java: 11 passed including live FastAPI contract. Canonical PostgreSQL queries consume actual Java XML. Independent read-only review has no remaining findings. Applied transactionally after verified full backup; original table OIDs, columns, comments, rows and partitions preserved. Current database health: PostgreSQL and Redis true. Evidence: data/vehicle-consolidation-20261213/125657_268267/verification.json.
