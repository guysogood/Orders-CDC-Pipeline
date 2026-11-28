# ADR-004: Unknown member vs. inferred member for missing dimension rows

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

Events for different tables arrive independently and out of order. An order can arrive before the customer it belongs to (an **early-arriving fact**). A fact can also carry a key that never resolves, such as a NULL or garbage `customer_id` that slipped past silver. The fact's foreign key must point somewhere.

## Options

| Option | How it works | Pros | Cons |
|---|---|---|---|
| A. Drop the fact | Inner join to the dimension | Simple | Revenue silently disappears. Fails the reconciliation check. ❌ |
| B. **Unknown member** (key −1) | Unmatched facts get `customer_key = -1` | Simple; nothing is lost; easy to monitor (count of −1 rows) | The fact stays attached to "Unknown" until it is reprocessed |
| C. **Inferred member** | Insert a placeholder `dim_customer` row (`is_inferred = true`) using the natural key from the fact, then fill in its attributes when the real customer arrives (SCD1 update of that row) | The fact links to the right customer immediately | More complex: needs MERGE logic, and the placeholder must be updated rather than versioned |

## Key insight

Which option is right depends on the **gold load strategy**:
- If gold facts are **appended incrementally**, a fact written with −1 stays −1 forever unless you backfill it. That is when inferred members are worth the complexity.
- If gold is built as **materialized views that are recomputed on refresh** (the plan in star-schema.md), the join is re-evaluated every run. An early-arriving fact shows −1 for one refresh, then links correctly once the customer exists. It "self-heals".

## Recommendation

Use **B (unknown member, −1)** for every dimension, together with materialized-view gold:
- Early-arriving facts self-heal on the next refresh.
- Facts with truly unresolvable keys stay visible under "Unknown", and a DQ check alerts if `customer_key = -1` rows exceed a threshold (dq-spec.md).
- Document inferred members as the approach to use if gold moves to incremental appends at scale.

## Decision

**Option B: unknown member (key −1)** in every dimension, with gold built as materialized views that recompute on refresh.

- Early-arriving facts link correctly on the next refresh.
- Unresolvable keys stay visible under "Unknown" and are monitored by DQ check T5 (< 1%).
- If gold later moves to incremental appends, revisit this ADR and switch customer to inferred members (option C).
