# Data dictionary

This page lists every table analysts use, in `orders_<env>.gold`. The column descriptions are the comments declared in `src/orders_cdc_etl/transformations/gold.py`, the same text shown in Catalog Explorer. This page was generated from `information_schema` on 2026-11-29.

**How to read the keys:**
- Surrogate keys (`*_key`) are deterministic `xxhash64` hashes ([ADR-006](adr/006-surrogate-keys.md)).
- `-1` is the unknown member of each dimension ([ADR-004](adr/004-unknown-vs-inferred-member.md)).
- Grains are explained in [grain-declarations.md](grain-declarations.md), and the diagram is in [star-schema.md](star-schema.md).

**PII:** `dim_customer.email` and `dim_customer.phone` are tagged `pii` and masked unless the reader is in the `pii_readers` group (🔒 below).

## Dimensions

### `dim_customer`

Customer dimension. SCD2 on city, country and loyalty_tier (a new version when one of them changes); SCD1 on name, email and phone (always the current value, on every version). See ADR-001.

- **Grain:** One row per customer **version**; one current row per customer, plus the unknown member (−1).
- **Built from:** `silver_customers_history` (versions of city, country, tier), `silver_customers` (current name, email, phone)

| Column | Type | Description |
|---|---|---|
| `customer_key` | BIGINT | Surrogate key: xxhash64(customer_id, valid_from). -1 = unknown customer. |
| `customer_id` | BIGINT | Natural (durable) key from the source. Group by this for per-customer history. |
| `name` | STRING | Customer name (SCD1, current value). |
| `email` 🔒 | STRING | Email address (SCD1, PII). Masked unless you are in pii_readers. |
| `phone` 🔒 | STRING | Phone number (SCD1, PII). Masked unless you are in pii_readers. |
| `city` | STRING | City (SCD2). |
| `country` | STRING | ISO 3166-1 alpha-2 country code (SCD2). |
| `loyalty_tier` | STRING | Loyalty tier (SCD2). 'unknown' before the source added the column. |
| `valid_from` | TIMESTAMP | Start of this version (inclusive). |
| `valid_to` | TIMESTAMP | End of this version (exclusive). 9999-12-31 for the current version. |
| `is_current` | BOOLEAN | True for the version that is valid now. |

### `dim_product`

Product dimension, SCD1 (current values only), with the category hierarchy flattened.

- **Grain:** One row per product (current values), plus the unknown member (−1).
- **Built from:** `silver_products`, `silver_categories` (leaf and parent)

| Column | Type | Description |
|---|---|---|
| `product_key` | BIGINT | Surrogate key: xxhash64(product_id). -1 = unknown product. |
| `product_id` | BIGINT | Natural key from the source. |
| `name` | STRING | Product name (current). |
| `brand` | STRING | Brand. |
| `category` | STRING | Leaf category (current). |
| `parent_category` | STRING | Top-level category. Equals category for top-level categories. |
| `is_active` | BOOLEAN | Whether the product is currently sold. |

### `dim_date`

Calendar dimension, one row per day (2025-01-01 to 2027-12-31). Plays several roles in the facts.

- **Grain:** One row per calendar day, 2025-01-01 to 2027-12-31, plus the unknown member (−1).
- **Built from:** Generated

| Column | Type | Description |
|---|---|---|
| `date_key` | INT | Surrogate key yyyymmdd. -1 = unknown date. |
| `date` | DATE | Calendar date. |
| `day_of_week` | STRING | Monday ... Sunday. |
| `day_of_month` | INT | 1-31. |
| `week_of_year` | INT | ISO week number. |
| `month` | INT | 1-12. |
| `month_name` | STRING | January ... December. |
| `quarter` | INT | 1-4. |
| `year` | INT | Calendar year. |
| `is_weekend` | BOOLEAN | Saturday or Sunday. |

### `dim_payment_method`

Payment method dimension (SCD1).

- **Grain:** One row per payment method, plus the unknown member (−1).
- **Built from:** Distinct `method` in `silver_payments`; groups mapped in `gold.py`

| Column | Type | Description |
|---|---|---|
| `payment_method_key` | BIGINT | Surrogate key: xxhash64(method). -1 = unknown method. |
| `method` | STRING | Payment method code from the source. |
| `method_group` | STRING | Reporting group of the method. |

### `dim_order_status`

Order status dimension (static).

- **Grain:** One row per order status (5).
- **Built from:** Static values in `gold.py`

| Column | Type | Description |
|---|---|---|
| `status_key` | BIGINT | Surrogate key: xxhash64(status). |
| `status` | STRING | Order status. |
| `funnel_step` | INT | Position in the order funnel (cancelled = 99). |
| `is_terminal` | BOOLEAN | True if the order can't change any more (delivered, cancelled). |

## Facts

### `fact_order_items`

Sales transaction fact. Grain: one row per order line. Customer key is the version valid at order time. Revenue = SUM(net_amount) WHERE NOT is_cancelled (ADR-005).

- **Grain:** One row per order line.
- **Built from:** `silver_order_items`, `silver_orders`, `dim_customer` (point-in-time on `order_ts`), `dim_product`

| Column | Type | Description |
|---|---|---|
| `order_item_id` | BIGINT | Degenerate dimension and grain key: the order line. |
| `order_id` | BIGINT | Degenerate dimension: the order. Use COUNT(DISTINCT order_id) for order counts. |
| `customer_key` | BIGINT | dim_customer version valid at order time (-1 = unknown). |
| `product_key` | BIGINT | dim_product (-1 = unknown). |
| `order_date_key` | INT | dim_date: order date (-1 = order header not received yet). |
| `quantity` | INT | Units ordered (additive). |
| `unit_price` | DECIMAL(12,2) | Price per unit at time of sale (non-additive: never SUM). |
| `discount_amount` | DECIMAL(12,2) | Discount on the line (additive). |
| `gross_amount` | DECIMAL(14,2) | quantity * unit_price (additive). |
| `net_amount` | DECIMAL(14,2) | gross_amount - discount_amount (additive). The revenue measure. |
| `is_cancelled` | BOOLEAN | True if the order was cancelled. Exclude from revenue. |

### `fact_payments`

Payment transaction fact. Grain: one row per payment attempt (successful or failed).

- **Grain:** One row per payment attempt.
- **Built from:** `silver_payments`, `silver_orders`, `dim_customer` (point-in-time on `paid_ts`), `dim_payment_method`

| Column | Type | Description |
|---|---|---|
| `payment_id` | BIGINT | Degenerate dimension and grain key: the payment attempt. |
| `order_id` | BIGINT | Degenerate dimension: the order paid for. |
| `customer_key` | BIGINT | dim_customer version valid at payment time (-1 = unknown). |
| `payment_date_key` | INT | dim_date: payment date. |
| `payment_method_key` | BIGINT | dim_payment_method (-1 = unknown). |
| `amount` | DECIMAL(12,2) | Amount attempted (additive). |
| `is_successful` | BOOLEAN | True if the payment succeeded. AVG(CAST(... AS INT)) = success rate. |

### `fact_order_lifecycle`

Fulfilment accumulating snapshot. Grain: one row per order, updated as milestones happen. A milestone not reached yet is NULL (not -1).

- **Grain:** One row per order, updated as milestones occur.
- **Built from:** `silver_orders`, `silver_order_status_history`, `silver_order_items`, `dim_customer` (point-in-time on `order_ts`)

| Column | Type | Description |
|---|---|---|
| `order_id` | BIGINT | Degenerate dimension and grain key: the order. |
| `customer_key` | BIGINT | dim_customer version valid when the order was placed (-1 = unknown). |
| `current_status_key` | BIGINT | dim_order_status: status now. |
| `placed_date_key` | INT | dim_date (role: placed). |
| `paid_date_key` | INT | dim_date (role: paid). NULL if not paid. |
| `shipped_date_key` | INT | dim_date (role: shipped). NULL if not shipped. |
| `delivered_date_key` | INT | dim_date (role: delivered). NULL if not delivered. |
| `cancelled_date_key` | INT | dim_date (role: cancelled). NULL if not cancelled. |
| `order_net_amount` | DECIMAL(14,2) | Sum of net_amount of the order's live lines. |
| `hours_placed_to_paid` | DOUBLE | Hours from placed to paid (NULL until both happened). |
| `hours_paid_to_shipped` | DOUBLE | Hours from paid to shipped. |
| `hours_shipped_to_delivered` | DOUBLE | Hours from shipped to delivered. |

### `fact_daily_order_backlog`

Open-order periodic snapshot. Grain: one row per day per open (non-terminal) status, at end of day. Semi-additive: sum across statuses, never across days.

- **Grain:** One row per day per open order status, at end of day.
- **Built from:** `silver_order_status_history`, `silver_order_items`, `dim_date`

| Column | Type | Description |
|---|---|---|
| `date_key` | INT | dim_date: snapshot day (status as of 23:59:59). |
| `status_key` | BIGINT | dim_order_status: an open status (placed, paid, shipped). |
| `order_count` | BIGINT | Open orders in this status at end of day (semi-additive). |
| `total_value` | DECIMAL(18,2) | Sum of order_net_amount of those orders (semi-additive). |

## Other layers (for engineers)

Analysts should use gold only. Bronze and silver hold raw PII and are restricted to engineers. On Free Edition that restriction is declared but not enforced; see [ADR-000](adr/000-free-edition-constraints.md).

| Schema | Table | Type | What it holds |
|---|---|---|---|
| bronze | `bronze_categories` | Streaming table | Bronze, raw CDC events for source table 'categories', append-only. Category hierarchy (two levels). |
| bronze | `bronze_customers` | Streaming table | Bronze, raw CDC events for source table 'customers', append-only. Customer master data. loyalty_tier appears after the schema change. |
| bronze | `bronze_order_items` | Streaming table | Bronze, raw CDC events for source table 'order_items', append-only. Order lines. Lines can be hard-deleted shortly after the order is placed. |
| bronze | `bronze_orders` | Streaming table | Bronze, raw CDC events for source table 'orders', append-only. Order headers and status changes. |
| bronze | `bronze_payments` | Streaming table | Bronze, raw CDC events for source table 'payments', append-only. Payment attempts. amount arrives as a string. |
| bronze | `bronze_products` | Streaming table | Bronze, raw CDC events for source table 'products', append-only. Product catalogue. |
| silver | `silver_categories` | Streaming table | Silver, current state (SCD1). Product categories, two-level hierarchy (parent_category_id NULL = top level). Deleted rows are kept with _is_deleted = true. |
| silver | `silver_customers` | Streaming table | Silver, current state (SCD1). Customers, current state. loyalty_tier is NULL before the source added the column. Deleted rows are kept with _is_deleted = true. |
| silver | `silver_customers_history` | Streaming table | Silver, full customer history (SCD2): one row per version, valid from __START_AT until __END_AT (NULL = current). Source for gold dim_customer. |
| silver | `silver_order_items` | Streaming table | Silver, current state (SCD1). Order lines with the price agreed at time of sale. Deleted rows are kept with _is_deleted = true. |
| silver | `silver_order_status_history` | Materialized view | Silver, when each order first reached each status (one row per order and status). Source for gold fact_order_lifecycle. |
| silver | `silver_orders` | Streaming table | Silver, current state (SCD1). Order headers, current status. Deleted rows are kept with _is_deleted = true. |
| silver | `silver_payments` | Streaming table | Silver, current state (SCD1). Payment attempts (successful and failed). amount arrives as text and is cast to DECIMAL. Deleted rows are kept with _is_deleted = true. |
| silver | `silver_products` | Streaming table | Silver, current state (SCD1). Product catalogue. Prices are not here: the price at time of sale lives on order lines. Deleted rows are kept with _is_deleted = true. |
| silver | `silver_quarantine` | Streaming table | Rows that failed a data-quality rule in silver (see docs/dq-spec.md). Never silently dropped. |
| ops | `dq_results` | Table | History of table-level data-quality checks (src/dq/dq_checks.py). |
| ops | `pipeline_event_log` | Table | Pipeline event log: flow progress, expectation results, update status (published by the pipeline). |

Columns shared by every silver current-state table:

| Column | Meaning |
|---|---|
| `_event_ts` | Event time of the change that produced this version (the AUTO CDC sequencing column) |
| `_is_deleted` | True if the source deleted the row (soft delete, [ADR-005](adr/005-cancellations-and-deletes.md)) |
| `_source_file` | Landing file the event came from |
| `_ingest_ts` | When bronze ingested that file |
