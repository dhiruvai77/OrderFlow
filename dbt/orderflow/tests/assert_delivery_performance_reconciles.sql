
-- Verify source-to-mart totals and
-- valid monthly delivery classifications.

WITH source_totals AS (
    SELECT
        COUNT(*) AS eligible_orders,
        COUNT(*) FILTER (
            WHERE is_late_delivery IS TRUE
        ) AS late_orders,
        COUNT(*) FILTER (
            WHERE is_late_delivery IS FALSE
        ) AS on_time_orders,
        COUNT(*) FILTER (
            WHERE is_late_delivery IS NULL
        ) AS unknown_orders
    FROM {{ source('gold', 'fct_orders') }}
    WHERE is_delivery_metric_eligible IS TRUE
),

mart_totals AS (
    SELECT
        SUM(eligible_orders) AS eligible_orders,
        SUM(late_orders) AS late_orders,
        SUM(on_time_orders) AS on_time_orders,
        SUM(unknown_late_status_orders) AS unknown_orders
    FROM {{ ref('mart_delivery_performance') }}
),

failures AS (
    SELECT 'source_to_mart_totals' AS check_name
    FROM source_totals s
    CROSS JOIN mart_totals m
    WHERE s.eligible_orders IS DISTINCT FROM m.eligible_orders
       OR s.late_orders IS DISTINCT FROM m.late_orders
       OR s.on_time_orders IS DISTINCT FROM m.on_time_orders
       OR s.unknown_orders IS DISTINCT FROM m.unknown_orders

    UNION ALL

    SELECT 'monthly_classification_' || year_month
    FROM {{ ref('mart_delivery_performance') }}
    WHERE eligible_orders
          <> late_orders + on_time_orders + unknown_late_status_orders
       OR late_delivery_rate_pct NOT BETWEEN 0 AND 100
       OR late_delivery_rate_pct IS DISTINCT FROM
          ROUND(
              100.0 * late_orders / NULLIF(eligible_orders, 0),
              2
          )
)

SELECT *
FROM failures
