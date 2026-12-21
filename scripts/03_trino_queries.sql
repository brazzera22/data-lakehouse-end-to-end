-- ============================================================
-- Analytical Queries for Olist Data Lakehouse (Trino / SQL)
-- Layer: Silver & Gold
-- ============================================================

-- 1. Tren Pendapatan & Total Pesanan Bulanan (MoM)
SELECT
    order_month,
    SUM(total_orders) AS total_orders,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(SUM(total_revenue) / NULLIF(SUM(total_orders), 0), 2) AS avg_order_value
FROM lakehouse.gold.monthly_sales_by_state
GROUP BY order_month
ORDER BY order_month;

-- 2. Top 10 Negara Bagian (State) dengan Pendapatan Tertinggi
SELECT
    customer_state,
    SUM(total_orders) AS total_orders,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(
        100.0 * SUM(total_revenue) / SUM(SUM(total_revenue)) OVER (),
        2
    ) AS revenue_share_pct
FROM lakehouse.gold.monthly_sales_by_state
GROUP BY customer_state
ORDER BY total_revenue DESC
LIMIT 10;

-- 3. Analisis Ketepatan Waktu Pengiriman (SLA) dari Layer Silver
SELECT
    c.customer_state,
    COUNT(o.order_id) AS delivered_orders,
    ROUND(
        100.0 * AVG(
            CASE
                WHEN o.order_delivered_ts <= o.order_estimated_ts THEN 1.0
                ELSE 0.0
            END
        ),
        2
    ) AS on_time_delivery_rate_pct,
    ROUND(
        AVG(date_diff('day', o.order_purchase_ts, o.order_delivered_ts)),
        1
    ) AS avg_delivery_days
FROM lakehouse.silver.orders o
LEFT JOIN lakehouse.silver.customers c
    ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
  AND o.order_delivered_ts IS NOT NULL
  AND o.order_estimated_ts IS NOT NULL
GROUP BY c.customer_state
HAVING COUNT(o.order_id) >= 100
ORDER BY on_time_delivery_rate_pct ASC;

-- 4. Pertumbuhan Revenue Bulanan (Month-over-Month Growth)
WITH monthly_totals AS (
    SELECT
        order_month,
        ROUND(SUM(total_revenue), 2) AS revenue
    FROM lakehouse.gold.monthly_sales_by_state
    GROUP BY order_month
)
SELECT
    order_month,
    revenue,
    LAG(revenue) OVER (ORDER BY order_month) AS prev_month_revenue,
    ROUND(
        100.0 * (revenue - LAG(revenue) OVER (ORDER BY order_month))
        / NULLIF(LAG(revenue) OVER (ORDER BY order_month), 0),
        2
    ) AS mom_growth_pct
FROM monthly_totals
ORDER BY order_month;