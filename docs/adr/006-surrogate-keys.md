# ADR-006: How surrogate keys are generated

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

SCD2 dimensions need a surrogate key per version (`customer_key`), because the natural key `customer_id` repeats across versions. The project's definition of done includes: **"Full reprocess from raw files → identical gold output."**

## Options

| Option | How it works | Pros | Cons |
|---|---|---|---|
| Identity column (`GENERATED ALWAYS AS IDENTITY`) | Delta assigns increasing integers on insert | Small integers; familiar from warehouses | Values depend on insert order, so a full rebuild produces **different keys** and breaks the reprocessing test. Identity support in pipeline-managed tables and materialized views must be checked in the docs |
| `ROW_NUMBER()` over a sort | Compute keys at build time | Small integers, deterministic if the sort is total | Keys shift when an earlier version is inserted (a late event), so every downstream fact must be rebuilt |
| **Deterministic hash** | `xxhash64(customer_id, valid_from)` → BIGINT | Same input → same key on every rebuild and in every environment; no coordination; works in recomputed materialized views | Not human-friendly; tiny collision risk (negligible at this scale, and a uniqueness check in dq-spec.md would catch it) |

## Recommendation

Use the **deterministic hash** (`xxhash64` of natural key + `valid_from`; natural key only for non-SCD2 dimensions). Reserve **−1** for the unknown member. It fits materialized-view gold, makes the full-reprocess test pass by construction, and dev and prod produce identical keys.

The mock data's keys (1, 2, 3) are illustrative only. Real keys will be large BIGINTs.

## Decision

**Deterministic hash keys:**
- `xxhash64(natural_key, valid_from)` for SCD2 dimensions.
- `xxhash64(natural_key)` for the others.
- −1 is reserved for the unknown member.

Uniqueness is verified by DQ check T3.
