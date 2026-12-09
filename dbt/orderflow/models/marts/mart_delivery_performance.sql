
-- ==================================================
-- ORDERFLOW - MONTHLY DELIVERY PERFORMANCE
-- ==================================================
-- Grain: one row per purchase year-month
--
-- Only orders marked as eligible for delivery
-- metrics are included.
-- ==================================================

WITH eligible_orders AS (

    SELECT
        order_id,
        purchase_date_key,
        delivery_days,
        is_late_delivery

    FROM {{ source('gold', 'fct_orders') }}

    WHERE is_delivery_metric_eligible IS TRUE

),

calendar AS (

    SELECT
        date_key,
        year,
        month,
        year_month

    FROM {{ source('gold', 'dim_date') }}

),

monthly_summary AS (

    SELECT
        d.year,
        d.month,
        d.year_month,

        COUNT(*) AS eligible_orders,

        COUNT(*) FILTER (
            WHERE o.is_late_delivery IS TRUE
        ) AS late_orders,

        COUNT(*) FILTER (
            WHERE o.is_late_delivery IS FALSE
        ) AS on_time_orders,

        COUNT(*) FILTER (
            WHERE o.is_late_delivery IS NULL
        ) AS unknown_late_status_orders,

        ROUND(
            AVG(o.delivery_days)::NUMERIC,
            2
        ) AS avg_delivery_days

    FROM eligible_orders o

    INNER JOIN calendar d
        ON o.purchase_date_key = d.date_key

    GROUP BY
        d.year,
        d.month,
        d.year_month

)

SELECT
    year,
    month,
    year_month,
    eligible_orders,
    late_orders,
    on_time_orders,
    unknown_late_status_orders,
    avg_delivery_days,

    ROUND(
        100.0 * late_orders
        / NULLIF(eligible_orders, 0),
        2
    ) AS late_delivery_rate_pct

FROM monthly_summary
