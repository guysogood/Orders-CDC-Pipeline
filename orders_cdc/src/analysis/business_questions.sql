-- Business questions answered from the gold star schema (docs/business-questions.md).
-- Run in the SQL editor. Switch the catalog to orders_prod for production.
USE CATALOG orders_dev;
USE SCHEMA gold;

-- Q1. Revenue by product category by month ---------------------------------------------
SELECT d.year, d.month, p.parent_category, p.category,
       sum(f.net_amount) AS revenue
FROM fact_order_items f
JOIN dim_product p ON p.product_key = f.product_key
JOIN dim_date d ON d.date_key = f.order_date_key
WHERE NOT f.is_cancelled
GROUP BY ALL
ORDER BY d.year, d.month, revenue DESC;

-- Q2. Revenue by loyalty tier AS OF THE TIME OF PURCHASE --------------------------------
-- customer_key already points at the version valid on the order day (point-in-time key),
-- so this is a plain join. Orders before the tier column existed show 'unknown'.
SELECT c.loyalty_tier, count(DISTINCT f.order_id) AS orders, sum(f.net_amount) AS revenue
FROM fact_order_items f
JOIN dim_customer c ON c.customer_key = f.customer_key
WHERE NOT f.is_cancelled
GROUP BY ALL
ORDER BY revenue DESC;

-- Q3. Order funnel and drop-off ----------------------------------------------------------
SELECT count(placed_date_key) AS placed,
       count(paid_date_key) AS paid,
       count(shipped_date_key) AS shipped,
       count(delivered_date_key) AS delivered,
       count(cancelled_date_key) AS cancelled,
       round(count(paid_date_key) / count(placed_date_key), 4) AS placed_to_paid_rate,
       round(count(delivered_date_key) / count(paid_date_key), 4) AS paid_to_delivered_rate
FROM fact_order_lifecycle;

-- Q4. Average time from order to payment and to delivery (hours) ------------------------
SELECT round(avg(hours_placed_to_paid), 2) AS avg_hours_to_payment,
       round(avg(hours_placed_to_paid + hours_paid_to_shipped + hours_shipped_to_delivered), 2)
           AS avg_hours_to_delivery
FROM fact_order_lifecycle
WHERE delivered_date_key IS NOT NULL;

-- Q5. Repeat-purchase rate and customer lifetime value ----------------------------------
-- Group by the DURABLE customer_id, not customer_key (one customer has several SCD2 versions).
WITH per_customer AS (
    SELECT c.customer_id, count(DISTINCT f.order_id) AS orders, sum(f.net_amount) AS lifetime_value
    FROM fact_order_items f
    JOIN dim_customer c ON c.customer_key = f.customer_key
    WHERE NOT f.is_cancelled AND c.customer_key <> -1
    GROUP BY c.customer_id
)
SELECT count(*) AS customers_with_orders,
       round(count_if(orders >= 2) / count(*), 4) AS repeat_purchase_rate,
       round(avg(lifetime_value), 2) AS avg_lifetime_value,
       round(percentile(lifetime_value, 0.5), 2) AS median_lifetime_value
FROM per_customer;

-- Q6. Open-order backlog by status, per day (semi-additive: never sum across days) ------
SELECT d.date, s.status, b.order_count, b.total_value
FROM fact_daily_order_backlog b
JOIN dim_date d ON d.date_key = b.date_key
JOIN dim_order_status s ON s.status_key = b.status_key
ORDER BY d.date DESC, s.funnel_step
LIMIT 30;

-- Q7. Payment success rate by method -----------------------------------------------------
SELECT m.method_group, m.method, count(*) AS attempts,
       round(avg(CAST(f.is_successful AS INT)), 4) AS success_rate
FROM fact_payments f
JOIN dim_payment_method m ON m.payment_method_key = f.payment_method_key
GROUP BY ALL
ORDER BY attempts DESC;

-- Interview exercise: the fan-out trap ---------------------------------------------------
-- WRONG: joining lines and payments on order_id multiplies each line by each payment attempt.
SELECT sum(i.net_amount) AS revenue_wrong
FROM fact_order_items i
JOIN fact_payments p ON p.order_id = i.order_id
WHERE NOT i.is_cancelled;

-- RIGHT: aggregate each fact to the shared grain (order) first, then join ("drill across").
WITH lines AS (
    SELECT order_id, sum(net_amount) AS order_revenue FROM fact_order_items WHERE NOT is_cancelled GROUP BY order_id
),
paid AS (
    SELECT order_id, sum(amount) AS paid_amount FROM fact_payments WHERE is_successful GROUP BY order_id
)
SELECT sum(l.order_revenue) AS revenue, sum(p.paid_amount) AS collected
FROM lines l
LEFT JOIN paid p ON p.order_id = l.order_id;
