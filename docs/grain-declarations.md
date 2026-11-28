# Grain declarations

Kimball's four steps, applied once per business process: **(1)** pick the process, **(2)** declare the grain, **(3)** identify the dimensions, **(4)** identify the facts (measures). The grain is decided *before* the dimensions and measures, and every row of the table must match it.

## One-sentence grains

| Fact table | Grain |
|---|---|
| `fact_order_items` | One row per **order line** (`order_item_id`), as sold. |
| `fact_payments` | One row per **payment attempt** (`payment_id`), successful or failed. |
| `fact_order_lifecycle` | One row per **order** (`order_id`), updated in place as each milestone occurs. |
| `fact_daily_order_backlog` | One row per **calendar day per open order status**, measured at end of day. |

---

## 1. Sales: `fact_order_items` (transaction fact)

| Step | Decision |
|---|---|
| Process | Customers buying products |
| Grain | One row per order line |
| Dimensions | `dim_date` (order date), `dim_customer` (as of order time), `dim_product` (as of order time); degenerate `order_id`, `order_item_id` |
| Measures | `quantity`, `unit_price`, `discount_amount`, `gross_amount = quantity × unit_price`, `net_amount = gross_amount − discount_amount` |
| Flags | `is_cancelled` (see [ADR-005](adr/005-cancellations-and-deletes.md)) |

**Additivity:**
- `quantity`, `gross_amount`, `net_amount` and `discount_amount` are fully additive.
- `unit_price` is **non-additive**. Average it, or work it out as `SUM(gross) / SUM(quantity)`. Never sum it.

**Why line grain and not order grain:** see [ADR-002](adr/002-order-line-grain.md).

## 2. Payments: `fact_payments` (transaction fact)

| Step | Decision |
|---|---|
| Process | Customers paying for orders |
| Grain | One row per payment attempt |
| Dimensions | `dim_date` (payment date), `dim_customer` (as of payment time), `dim_payment_method`; degenerate `order_id`, `payment_id` |
| Measures | `amount` (additive), `is_successful` (0/1, so `AVG` = success rate) |

**Why attempts and not only successful payments:** Q7 (success rate) needs the failures. Filtering to `is_successful` gives collected revenue.

## 3. Fulfilment: `fact_order_lifecycle` (accumulating snapshot)

| Step | Decision |
|---|---|
| Process | An order moving through placed → paid → shipped → delivered (or cancelled) |
| Grain | One row per order, revisited as milestones happen |
| Dimensions | `dim_customer`, and `dim_date` playing five roles: `placed_date_key`, `paid_date_key`, `shipped_date_key`, `delivered_date_key`, `cancelled_date_key` |
| Measures | `hours_placed_to_paid`, `hours_paid_to_shipped`, `hours_shipped_to_delivered` (NULL until both milestones exist); `order_net_amount` |

**Source:** `silver_order_status_history`. Take the first timestamp of each status per order, then pivot.

**Unreached milestones:** a milestone not reached yet has a NULL date key. It is *not* the unknown member, because "hasn't happened" is a different thing from "we don't know".

## 4. Backlog: `fact_daily_order_backlog` (periodic snapshot)

| Step | Decision |
|---|---|
| Process | Monitoring open (not yet terminal) orders |
| Grain | One row per day per non-terminal status, at end of day |
| Dimensions | `dim_date` (snapshot date), `dim_order_status` |
| Measures | `order_count`, `total_value` (sum of order net amount) |

**Additivity:**
- Both measures are **semi-additive**. They can be summed across statuses, but **not across days**: an order open for 3 days is counted on each of those days.
- Across time, use the average or the end-of-period value.

**Build:** for each date in `dim_date` (within the data range), find each order's latest status at 23:59:59 that day, keep only the non-terminal statuses, then group by status.

**Empty days:** a day with no open orders has no rows (sparse). It doesn't get zero rows.
