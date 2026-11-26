# Business questions → model

If the model can't answer a question, the model is wrong. Every question below maps to one fact table plus its dimensions.

| # | Question | Fact | Dimensions | How |
|---|---|---|---|---|
| Q1 | Revenue by product category by day, week, month | `fact_order_items` | `dim_product`, `dim_date` (order date) | `SUM(net_amount)` grouped by `category` and `dim_date.day/week/month`. Excludes cancelled lines (see [ADR-005](adr/005-cancellations-and-deletes.md)) |
| Q2 | Revenue by loyalty tier **as of the time of purchase** | `fact_order_items` | `dim_customer` (SCD2), `dim_date` | Join on `customer_key`. The fact already holds the point-in-time key, so no date-range join is needed at query time (see [ADR-001](adr/001-scd2-customer-location-and-tier.md)) |
| Q3 | Order funnel placed → paid → shipped → delivered, and drop-off | `fact_order_lifecycle` | `dim_date` (role-playing), `dim_customer` | `COUNT(placed_date_key)`, `COUNT(paid_date_key)`, … ; drop-off is the difference between stages; `cancelled_date_key` shows where orders exit |
| Q4 | Average time from order to payment and to delivery | `fact_order_lifecycle` | `dim_date` | `AVG(hours_placed_to_paid)`; order to delivery = `AVG(hours_placed_to_paid + hours_paid_to_shipped + hours_shipped_to_delivered)` over delivered orders |
| Q5 | Repeat-purchase rate and customer lifetime value | `fact_order_items` | `dim_customer` | Group by the **durable** `customer_id`, not `customer_key`, because one customer has several SCD2 rows. Repeat rate = customers with ≥ 2 non-cancelled orders ÷ customers with ≥ 1. CLV = `SUM(net_amount)` per `customer_id` |
| Q6 | Open-order backlog by status, per day | `fact_daily_order_backlog` | `dim_date`, `dim_order_status` | Read directly: `order_count`, `total_value` per `date_key` × `status_key` |
| Q7 | Payment success rate by method | `fact_payments` | `dim_payment_method`, `dim_date` | `AVG(CASE WHEN is_successful THEN 1 ELSE 0 END)` per `method` (grain = payment *attempt*) |

## Bus matrix (which dimensions each fact uses)

The bus matrix is the Kimball tool for checking that dimensions are **conformed**: the same `dim_customer` and `dim_date` are shared across every fact, so results from different facts can be compared side by side.

| Fact \ Dimension | dim_date | dim_customer | dim_product | dim_payment_method | dim_order_status |
|---|---|---|---|---|---|
| fact_order_items | ✅ order date | ✅ | ✅ | | |
| fact_payments | ✅ payment date | ✅ | | ✅ | |
| fact_order_lifecycle | ✅ ×5 roles | ✅ | | | |
| fact_daily_order_backlog | ✅ snapshot date | | | | ✅ |

## Traps to watch for

- **Q2 vs. Q5 use different keys on purpose.** "As of purchase" uses the surrogate `customer_key`. "Per customer over all time" uses the natural `customer_id`. Grouping Q5 by `customer_key` would split one customer into several.
- **Fan-out:** never join `fact_order_items` to `fact_payments` directly on `order_id`. Each order would be multiplied by both its lines and its payments. Aggregate each fact to order level first ("drill across"), then join.
- **Revenue definition:** revenue = `net_amount` (after discount) on non-cancelled lines, in the order currency (THB). One definition, implemented once in gold. Multi-currency is future work.
