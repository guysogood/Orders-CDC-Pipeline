"""Gold: Kimball star schema for analysts (docs/star-schema.md, docs/grain-declarations.md).

Everything here is a materialized view over silver, recomputed on refresh. That makes gold
"self-healing" (ADR-004): a fact that arrived before its dimension row gets the unknown member
(-1) on one refresh and the right key on the next.

Keys (ADR-006): surrogate keys are deterministic hashes, xxhash64(natural_key[, valid_from]),
so a full rebuild gives identical keys. -1 is the unknown member of every dimension.

Every column has an explicit type and a comment; the comments are the data dictionary.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821 (spark is provided by the pipeline)
SILVER = f"{CATALOG}.{spark.conf.get('silver_schema')}"  # noqa: F821
GOLD = f"{CATALOG}.{spark.conf.get('gold_schema')}"  # noqa: F821
# Column-mask functions, created by src/governance/setup_governance.py before the first run.
MASKS = f"{CATALOG}.ops"

END_OF_TIME = "TIMESTAMP'9999-12-31 00:00:00'"
TERMINAL_STATUSES = "('delivered', 'cancelled')"


def escape(text: str) -> str:
    """Escape a value for a single-quoted Spark SQL string literal."""
    return text.replace("\\", "\\\\").replace("'", "\\'")


def gold_view(name: str, comment: str, columns: list[tuple], sql: str) -> None:
    """Materialized view with a declared, commented schema. The query result is cast to that schema.

    columns: (name, type, comment) or (name, type, comment, mask_function).
    """
    schema = ", ".join(
        f"{col[0]} {col[1]} COMMENT '{escape(col[2])}'" + (f" MASK {col[3]}" if len(col) > 3 else "") for col in columns
    )

    @dp.materialized_view(
        name=f"{GOLD}.{name}",
        comment=comment,
        schema=schema,
        table_properties={"quality": "gold"},
    )
    def view():
        df = spark.sql(sql)  # noqa: F821
        return df.select(*[F.col(col[0]).cast(col[1]).alias(col[0]) for col in columns])


def pit_join(alias: str, customer_id: str, ts: str) -> str:
    """Point-in-time join to dim_customer: the version that was valid at the event time."""
    return (
        f"LEFT JOIN {GOLD}.dim_customer {alias} ON {alias}.customer_id = {customer_id} "
        f"AND {ts} >= {alias}.valid_from AND {ts} < {alias}.valid_to AND {alias}.customer_key <> -1"
    )


def date_key(ts: str) -> str:
    return f"coalesce(CAST(date_format({ts}, 'yyyyMMdd') AS INT), -1)"


# =========================================================================== dimensions

gold_view(
    "dim_customer",
    "Customer dimension. SCD2 on city, country and loyalty_tier (a new version when one of them changes); "
    "SCD1 on name, email and phone (always the current value, on every version). See ADR-001.",
    [
        ("customer_key", "BIGINT", "Surrogate key: xxhash64(customer_id, valid_from). -1 = unknown customer."),
        ("customer_id", "BIGINT", "Natural (durable) key from the source. Group by this for per-customer history."),
        ("name", "STRING", "Customer name (SCD1, current value)."),
        ("email", "STRING", "Email address (SCD1, PII). Masked unless you are in pii_readers.", f"{MASKS}.mask_email"),
        ("phone", "STRING", "Phone number (SCD1, PII). Masked unless you are in pii_readers.", f"{MASKS}.mask_phone"),
        ("city", "STRING", "City (SCD2)."),
        ("country", "STRING", "ISO 3166-1 alpha-2 country code (SCD2)."),
        ("loyalty_tier", "STRING", "Loyalty tier (SCD2). 'unknown' before the source added the column."),
        ("valid_from", "TIMESTAMP", "Start of this version (inclusive)."),
        ("valid_to", "TIMESTAMP", "End of this version (exclusive). 9999-12-31 for the current version."),
        ("is_current", "BOOLEAN", "True for the version that is valid now."),
    ],
    f"""
    WITH history AS (
        SELECT customer_id, city, country, coalesce(loyalty_tier, 'unknown') AS loyalty_tier,
               _is_deleted, __START_AT AS start_at
        FROM {SILVER}.silver_customers_history
    ),
    -- gaps and islands: a new island starts whenever an SCD2 attribute (or the deleted flag) changes;
    -- versions that differ only in SCD1 attributes (name, phone, ...) are merged.
    marked AS (
        SELECT *,
               CASE WHEN lag(city) OVER w <=> city AND lag(country) OVER w <=> country
                     AND lag(loyalty_tier) OVER w <=> loyalty_tier AND lag(_is_deleted) OVER w <=> _is_deleted
                    THEN 0 ELSE 1 END AS starts_island
        FROM history
        WINDOW w AS (PARTITION BY customer_id ORDER BY start_at)
    ),
    islands AS (
        SELECT *, sum(starts_island) OVER (PARTITION BY customer_id ORDER BY start_at
                                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS island
        FROM marked
    ),
    versions AS (
        SELECT customer_id, island, city, country, loyalty_tier, _is_deleted, min(start_at) AS valid_from
        FROM islands
        GROUP BY customer_id, island, city, country, loyalty_tier, _is_deleted
    ),
    ranged AS (
        SELECT *, coalesce(lead(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from),
                           {END_OF_TIME}) AS valid_to
        FROM versions
    )
    SELECT xxhash64(r.customer_id, r.valid_from) AS customer_key, r.customer_id,
           c.name, c.email, c.phone, r.city, r.country, r.loyalty_tier,
           r.valid_from, r.valid_to, r.valid_to = {END_OF_TIME} AS is_current
    FROM ranged r
    JOIN {SILVER}.silver_customers c ON c.customer_id = r.customer_id
    WHERE NOT r._is_deleted   -- a deleted customer's last live version simply ends at the delete
    UNION ALL
    SELECT -1, -1, 'Unknown', NULL, NULL, 'Unknown', 'Unknown', 'unknown',
           TIMESTAMP'1900-01-01 00:00:00', {END_OF_TIME}, true
    """,
)

gold_view(
    "dim_product",
    "Product dimension, SCD1 (current values only), with the category hierarchy flattened.",
    [
        ("product_key", "BIGINT", "Surrogate key: xxhash64(product_id). -1 = unknown product."),
        ("product_id", "BIGINT", "Natural key from the source."),
        ("name", "STRING", "Product name (current)."),
        ("brand", "STRING", "Brand."),
        ("category", "STRING", "Leaf category (current)."),
        ("parent_category", "STRING", "Top-level category. Equals category for top-level categories."),
        ("is_active", "BOOLEAN", "Whether the product is currently sold."),
    ],
    f"""
    SELECT xxhash64(p.product_id) AS product_key, p.product_id, p.name, p.brand,
           coalesce(c.name, 'Unknown') AS category, coalesce(parent.name, c.name, 'Unknown') AS parent_category,
           p.is_active
    FROM {SILVER}.silver_products p
    LEFT JOIN {SILVER}.silver_categories c ON c.category_id = p.category_id AND NOT c._is_deleted
    LEFT JOIN {SILVER}.silver_categories parent ON parent.category_id = c.parent_category_id AND NOT parent._is_deleted
    WHERE NOT p._is_deleted
    UNION ALL
    SELECT -1, -1, 'Unknown', 'Unknown', 'Unknown', 'Unknown', false
    """,
)

gold_view(
    "dim_date",
    "Calendar dimension, one row per day (2025-01-01 to 2027-12-31). Plays several roles in the facts.",
    [
        ("date_key", "INT", "Surrogate key yyyymmdd. -1 = unknown date."),
        ("date", "DATE", "Calendar date."),
        ("day_of_week", "STRING", "Monday ... Sunday."),
        ("day_of_month", "INT", "1-31."),
        ("week_of_year", "INT", "ISO week number."),
        ("month", "INT", "1-12."),
        ("month_name", "STRING", "January ... December."),
        ("quarter", "INT", "1-4."),
        ("year", "INT", "Calendar year."),
        ("is_weekend", "BOOLEAN", "Saturday or Sunday."),
    ],
    """
    SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS date, date_format(d, 'EEEE') AS day_of_week,
           day(d) AS day_of_month, weekofyear(d) AS week_of_year, month(d) AS month,
           date_format(d, 'MMMM') AS month_name, quarter(d) AS quarter, year(d) AS year,
           dayofweek(d) IN (1, 7) AS is_weekend
    FROM (SELECT explode(sequence(DATE'2025-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS d) AS days
    UNION ALL
    SELECT -1, NULL, 'Unknown', NULL, NULL, NULL, 'Unknown', NULL, NULL, NULL
    """,
)

gold_view(
    "dim_payment_method",
    "Payment method dimension (SCD1).",
    [
        ("payment_method_key", "BIGINT", "Surrogate key: xxhash64(method). -1 = unknown method."),
        ("method", "STRING", "Payment method code from the source."),
        ("method_group", "STRING", "Reporting group of the method."),
    ],
    f"""
    SELECT xxhash64(method) AS payment_method_key, method,
           CASE method WHEN 'credit_card' THEN 'Card'
                       WHEN 'promptpay' THEN 'Bank transfer / QR'
                       WHEN 'bank_transfer' THEN 'Bank transfer / QR'
                       WHEN 'e_wallet' THEN 'E-wallet'
                       WHEN 'cod' THEN 'Cash on delivery'
                       ELSE 'Other' END AS method_group
    FROM (SELECT DISTINCT method FROM {SILVER}.silver_payments WHERE method IS NOT NULL) AS methods
    UNION ALL
    SELECT -1, 'Unknown', 'Unknown'
    """,
)

gold_view(
    "dim_order_status",
    "Order status dimension (static).",
    [
        ("status_key", "BIGINT", "Surrogate key: xxhash64(status)."),
        ("status", "STRING", "Order status."),
        ("funnel_step", "INT", "Position in the order funnel (cancelled = 99)."),
        ("is_terminal", "BOOLEAN", "True if the order can't change any more (delivered, cancelled)."),
    ],
    """
    SELECT xxhash64(status) AS status_key, status, funnel_step, is_terminal
    FROM VALUES ('placed', 1, false), ('paid', 2, false), ('shipped', 3, false),
                ('delivered', 4, true), ('cancelled', 99, true) AS s(status, funnel_step, is_terminal)
    """,
)

# =========================================================================== facts

gold_view(
    "fact_order_items",
    "Sales transaction fact. Grain: one row per order line. Customer key is the version valid at order time. "
    "Revenue = SUM(net_amount) WHERE NOT is_cancelled (ADR-005).",
    [
        ("order_item_id", "BIGINT", "Degenerate dimension and grain key: the order line."),
        ("order_id", "BIGINT", "Degenerate dimension: the order. Use COUNT(DISTINCT order_id) for order counts."),
        ("customer_key", "BIGINT", "dim_customer version valid at order time (-1 = unknown)."),
        ("product_key", "BIGINT", "dim_product (-1 = unknown)."),
        ("order_date_key", "INT", "dim_date: order date (-1 = order header not received yet)."),
        ("quantity", "INT", "Units ordered (additive)."),
        ("unit_price", "DECIMAL(12,2)", "Price per unit at time of sale (non-additive: never SUM)."),
        ("discount_amount", "DECIMAL(12,2)", "Discount on the line (additive)."),
        ("gross_amount", "DECIMAL(14,2)", "quantity * unit_price (additive)."),
        ("net_amount", "DECIMAL(14,2)", "gross_amount - discount_amount (additive). The revenue measure."),
        ("is_cancelled", "BOOLEAN", "True if the order was cancelled. Exclude from revenue."),
    ],
    f"""
    SELECT i.order_item_id, i.order_id,
           coalesce(dc.customer_key, -1) AS customer_key,
           coalesce(dp.product_key, -1) AS product_key,
           {date_key("o.order_ts")} AS order_date_key,
           i.quantity, i.unit_price, i.discount_amount,
           i.quantity * i.unit_price AS gross_amount,
           i.quantity * i.unit_price - i.discount_amount AS net_amount,
           coalesce(o.status = 'cancelled', false) AS is_cancelled
    FROM {SILVER}.silver_order_items i
    LEFT JOIN {SILVER}.silver_orders o ON o.order_id = i.order_id AND NOT o._is_deleted
    {pit_join("dc", "o.customer_id", "o.order_ts")}
    LEFT JOIN {GOLD}.dim_product dp ON dp.product_id = i.product_id AND dp.product_key <> -1
    WHERE NOT i._is_deleted
    """,
)

gold_view(
    "fact_payments",
    "Payment transaction fact. Grain: one row per payment attempt (successful or failed).",
    [
        ("payment_id", "BIGINT", "Degenerate dimension and grain key: the payment attempt."),
        ("order_id", "BIGINT", "Degenerate dimension: the order paid for."),
        ("customer_key", "BIGINT", "dim_customer version valid at payment time (-1 = unknown)."),
        ("payment_date_key", "INT", "dim_date: payment date."),
        ("payment_method_key", "BIGINT", "dim_payment_method (-1 = unknown)."),
        ("amount", "DECIMAL(12,2)", "Amount attempted (additive)."),
        ("is_successful", "BOOLEAN", "True if the payment succeeded. AVG(CAST(... AS INT)) = success rate."),
    ],
    f"""
    SELECT p.payment_id, p.order_id,
           coalesce(dc.customer_key, -1) AS customer_key,
           {date_key("p.paid_ts")} AS payment_date_key,
           coalesce(pm.payment_method_key, -1) AS payment_method_key,
           p.amount, p.status = 'success' AS is_successful
    FROM {SILVER}.silver_payments p
    LEFT JOIN {SILVER}.silver_orders o ON o.order_id = p.order_id AND NOT o._is_deleted
    {pit_join("dc", "o.customer_id", "p.paid_ts")}
    LEFT JOIN {GOLD}.dim_payment_method pm ON pm.method = p.method AND pm.payment_method_key <> -1
    WHERE NOT p._is_deleted
    """,
)

ORDER_TOTALS = f"""
    SELECT order_id, sum(quantity * unit_price - discount_amount) AS order_net_amount
    FROM {SILVER}.silver_order_items WHERE NOT _is_deleted GROUP BY order_id
"""

gold_view(
    "fact_order_lifecycle",
    "Fulfilment accumulating snapshot. Grain: one row per order, updated as milestones happen. "
    "A milestone not reached yet is NULL (not -1).",
    [
        ("order_id", "BIGINT", "Degenerate dimension and grain key: the order."),
        ("customer_key", "BIGINT", "dim_customer version valid when the order was placed (-1 = unknown)."),
        ("current_status_key", "BIGINT", "dim_order_status: status now."),
        ("placed_date_key", "INT", "dim_date (role: placed)."),
        ("paid_date_key", "INT", "dim_date (role: paid). NULL if not paid."),
        ("shipped_date_key", "INT", "dim_date (role: shipped). NULL if not shipped."),
        ("delivered_date_key", "INT", "dim_date (role: delivered). NULL if not delivered."),
        ("cancelled_date_key", "INT", "dim_date (role: cancelled). NULL if not cancelled."),
        ("order_net_amount", "DECIMAL(14,2)", "Sum of net_amount of the order's live lines."),
        ("hours_placed_to_paid", "DOUBLE", "Hours from placed to paid (NULL until both happened)."),
        ("hours_paid_to_shipped", "DOUBLE", "Hours from paid to shipped."),
        ("hours_shipped_to_delivered", "DOUBLE", "Hours from shipped to delivered."),
    ],
    f"""
    WITH milestones AS (
        SELECT order_id,
               min(CASE WHEN status = 'placed' THEN status_ts END) AS placed_ts,
               min(CASE WHEN status = 'paid' THEN status_ts END) AS paid_ts,
               min(CASE WHEN status = 'shipped' THEN status_ts END) AS shipped_ts,
               min(CASE WHEN status = 'delivered' THEN status_ts END) AS delivered_ts,
               min(CASE WHEN status = 'cancelled' THEN status_ts END) AS cancelled_ts
        FROM {SILVER}.silver_order_status_history
        GROUP BY order_id
    ),
    totals AS ({ORDER_TOTALS})
    SELECT o.order_id,
           coalesce(dc.customer_key, -1) AS customer_key,
           xxhash64(o.status) AS current_status_key,
           {date_key("coalesce(m.placed_ts, o.order_ts)")} AS placed_date_key,
           CAST(date_format(m.paid_ts, 'yyyyMMdd') AS INT) AS paid_date_key,
           CAST(date_format(m.shipped_ts, 'yyyyMMdd') AS INT) AS shipped_date_key,
           CAST(date_format(m.delivered_ts, 'yyyyMMdd') AS INT) AS delivered_date_key,
           CAST(date_format(m.cancelled_ts, 'yyyyMMdd') AS INT) AS cancelled_date_key,
           coalesce(t.order_net_amount, 0) AS order_net_amount,
           round((unix_timestamp(m.paid_ts) - unix_timestamp(m.placed_ts)) / 3600.0, 2) AS hours_placed_to_paid,
           round((unix_timestamp(m.shipped_ts) - unix_timestamp(m.paid_ts)) / 3600.0, 2) AS hours_paid_to_shipped,
           round((unix_timestamp(m.delivered_ts) - unix_timestamp(m.shipped_ts)) / 3600.0, 2)
               AS hours_shipped_to_delivered
    FROM {SILVER}.silver_orders o
    LEFT JOIN milestones m ON m.order_id = o.order_id
    LEFT JOIN totals t ON t.order_id = o.order_id
    {pit_join("dc", "o.customer_id", "o.order_ts")}
    WHERE NOT o._is_deleted
    """,
)

gold_view(
    "fact_daily_order_backlog",
    "Open-order periodic snapshot. Grain: one row per day per open (non-terminal) status, at end of day. "
    "Semi-additive: sum across statuses, never across days.",
    [
        ("date_key", "INT", "dim_date: snapshot day (status as of 23:59:59)."),
        ("status_key", "BIGINT", "dim_order_status: an open status (placed, paid, shipped)."),
        ("order_count", "BIGINT", "Open orders in this status at end of day (semi-additive)."),
        ("total_value", "DECIMAL(18,2)", "Sum of order_net_amount of those orders (semi-additive)."),
    ],
    f"""
    WITH intervals AS (
        SELECT order_id, status, status_ts,
               lead(status_ts) OVER (PARTITION BY order_id ORDER BY status_ts) AS next_ts
        FROM {SILVER}.silver_order_status_history
    ),
    last_day AS (SELECT to_date(max(_event_ts)) AS d FROM {SILVER}.silver_orders),
    open_at_end_of_day AS (
        SELECT dd.date_key, i.order_id, i.status
        FROM intervals i
        CROSS JOIN last_day ld
        JOIN {GOLD}.dim_date dd
          ON dd.date BETWEEN to_date(i.status_ts) AND coalesce(to_date(i.next_ts), ld.d)
         AND i.status_ts < dd.date + INTERVAL 1 DAY                        -- reached by end of day
         AND (i.next_ts IS NULL OR i.next_ts >= dd.date + INTERVAL 1 DAY)  -- not left by end of day
        WHERE i.status NOT IN {TERMINAL_STATUSES}
          AND dd.date <= ld.d
    ),
    totals AS ({ORDER_TOTALS})
    SELECT b.date_key, xxhash64(b.status) AS status_key,
           count(*) AS order_count, coalesce(sum(t.order_net_amount), 0) AS total_value
    FROM open_at_end_of_day b
    LEFT JOIN totals t ON t.order_id = b.order_id
    GROUP BY b.date_key, b.status
    """,
)
