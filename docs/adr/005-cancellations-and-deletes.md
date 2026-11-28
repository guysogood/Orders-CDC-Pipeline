# ADR-005: How cancellations and source deletes are represented

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

There are three different situations, and they need not share one answer:
1. **Order cancelled:** a business event. The order existed and then was cancelled (status `cancelled`).
2. **Source row hard-deleted:** the CDC feed sends `op = 'd'` (for example, a mistaken order line removed by an admin).
3. **Refund after payment:** money comes back after revenue was recognised (future work).

## Options

| Option | How it works | Pros | Cons |
|---|---|---|---|
| Remove the row | Delete the fact row | Revenue is "clean" | History is lost; past reports change silently; counting cancellations is impossible |
| **Soft-delete / flag** | Keep the row, `is_cancelled = true` (or `is_deleted`) | History kept; cancellations countable; simple filter | Every revenue query must remember the filter. Mitigate with a view or metric definition |
| **Reversing entry** | Insert a negative row that cancels the original | Fully auditable; sums over any period are correct "as booked"; standard accounting practice | More rows; query logic gets harder (net quantities); overkill for orders cancelled before payment |

## Recommendation

Use a different technique for each case:

| Case | Technique | Why |
|---|---|---|
| Order cancelled | **Flag** `is_cancelled` on `fact_order_items` (status itself lives in `fact_order_lifecycle`) | It's a state of the order, not an accounting correction. Usually happens before shipping |
| Source hard delete (`op = 'd'`) | **Soft delete** in silver (`_is_deleted = true`, via AUTO CDC delete handling). Gold excludes deleted rows | Keeps bronze/silver auditable while gold reflects the source's current truth |
| Refund (future) | **Reversing entry** in a refunds fact | Money already recognised must be reversed, not overwritten, so past periods stay reproducible |

Revenue is defined once as `SUM(net_amount) WHERE NOT is_cancelled`, ideally exposed as a metric view so nobody forgets the filter.

## Decision

Use the recommendation:
- **Cancelled orders:** `is_cancelled` flag on `fact_order_items`.
- **Source hard deletes:** soft delete (`_is_deleted`) in silver, excluded from gold.
- **Refunds (future work):** reversing entries in a refunds fact.

Revenue = `SUM(net_amount) WHERE NOT is_cancelled`, defined once in gold.
