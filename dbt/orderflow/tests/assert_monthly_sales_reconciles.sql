
-- Return a row if monthly sales totals
-- disagree with the original Gold facts.

WITH source_totals AS (
    SELECT
        SUM(price) AS merchandise_value,
        SUM(freight_value) AS freight_value,
        SUM(total_item_value) AS listed_value,
        COUNT(*) AS item_count
    FROM {{ source('gold', 'fct_order_items') }}
),

mart_totals AS (
    SELECT
        SUM(merchandise_value) AS merchandise_value,
        SUM(freight_value) AS freight_value,
        SUM(total_listed_value) AS listed_value,
        SUM(total_items) AS item_count
    FROM {{ ref('mart_monthly_sales') }}
)

SELECT
    s.merchandise_value AS source_merchandise,
    m.merchandise_value AS mart_merchandise,
    s.listed_value AS source_listed,
    m.listed_value AS mart_listed
FROM source_totals s
CROSS JOIN mart_totals m
WHERE s.merchandise_value IS DISTINCT FROM m.merchandise_value
   OR s.freight_value IS DISTINCT FROM m.freight_value
   OR s.listed_value IS DISTINCT FROM m.listed_value
   OR s.item_count IS DISTINCT FROM m.item_count
