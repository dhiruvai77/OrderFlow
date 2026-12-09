
-- ==================================================
-- ORDERFLOW - MONTHLY SALES PERFORMANCE
-- ==================================================
-- Grain: one row per purchase year and month
--
-- Merchandise and freight are measured from
-- order items, not from payment transactions.
--
-- This avoids duplicating amounts when an order
-- has multiple payment records.
-- ==================================================

WITH order_items AS (

    SELECT
        order_id,
        order_item_id,
        purchase_date_key,
        price,
        freight_value,
        total_item_value

    FROM {{ source('gold', 'fct_order_items') }}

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

        COUNT(DISTINCT i.order_id) AS total_orders,

        COUNT(*) AS total_items,

        SUM(i.price) AS merchandise_value,

        SUM(i.freight_value) AS freight_value,

        SUM(i.total_item_value) AS total_listed_value

    FROM order_items i

    INNER JOIN calendar d
        ON i.purchase_date_key = d.date_key

    GROUP BY
        d.year,
        d.month,
        d.year_month

)

SELECT
    year,
    month,
    year_month,
    total_orders,
    total_items,
    merchandise_value,
    freight_value,
    total_listed_value,

    ROUND(
        total_listed_value
        / NULLIF(total_orders, 0),
        2
    ) AS avg_listed_value_per_order

FROM monthly_summary
